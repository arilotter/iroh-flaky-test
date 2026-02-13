use anyhow::Result;
use futures::future::join_all;
use iroh::{
    Endpoint, SecretKey,
    address_lookup::MemoryLookup,
    protocol::{AccessLimit, Router},
};
use iroh_gossip::{
    Gossip, TopicId,
    api::{Event, Message},
};
use rand::Rng;
use std::sync::{Arc, RwLock};
use std::{collections::HashSet, time::Duration};
use tokio_stream::StreamExt;
use tracing::info;

use iroh::EndpointId;

pub trait Allowlist: std::fmt::Debug + Clone {
    fn allowed(&self, addr: EndpointId) -> bool;
}

#[derive(Debug, Clone)]
pub struct AllowDynamic {
    allowed_nodes: Arc<RwLock<HashSet<EndpointId>>>,
}

impl AllowDynamic {
    pub fn new() -> Self {
        AllowDynamic {
            allowed_nodes: Arc::new(RwLock::new(HashSet::new())),
        }
    }

    pub fn with_nodes(nodes: impl IntoIterator<Item = EndpointId>) -> Self {
        AllowDynamic {
            allowed_nodes: Arc::new(RwLock::new(nodes.into_iter().collect())),
        }
    }

    pub fn add(&self, addr: EndpointId) {
        self.allowed_nodes
            .write()
            .expect("RwLock poisoned")
            .insert(addr);
    }

    pub fn remove(&self, addr: &EndpointId) {
        self.allowed_nodes
            .write()
            .expect("RwLock poisoned")
            .remove(addr);
    }

    pub fn set(&self, nodes: impl IntoIterator<Item = EndpointId>) {
        *self.allowed_nodes.write().expect("RwLock poisoned") = nodes.into_iter().collect();
    }

    pub fn clear(&self) {
        self.allowed_nodes.write().expect("RwLock poisoned").clear();
    }
}

impl Allowlist for AllowDynamic {
    fn allowed(&self, addr: EndpointId) -> bool {
        self.allowed_nodes
            .read()
            .expect("RwLock poisoned")
            .contains(&addr)
    }
}

impl Default for AllowDynamic {
    fn default() -> Self {
        Self::new()
    }
}

/// Tests the allowlist functionality by:
/// 1. Setting up N_CLIENTS routers where only N_ALLOWED are whitelisted
/// 2. Having each client broadcast a message
/// 3. Verifying that only messages from allowed clients are received
#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    const N_CLIENTS: u8 = 4;
    const N_ALLOWED: u8 = 3;

    // randomly initialized topic ID bytes.
    let gossip_topic: TopicId = TopicId::from_bytes(std::array::from_fn(|_| rand::rng().random()));

    const _: () = assert!(N_ALLOWED < N_CLIENTS);

    let keys: Vec<SecretKey> = (0..N_CLIENTS)
        .map(|_| SecretKey::generate(&mut rand::rng()))
        .collect();

    let pubkeys: Vec<_> = keys
        .iter()
        .take(N_ALLOWED as usize)
        .map(|k| k.public())
        .collect();

    // create a router for each key
    let routers = join_all(
        keys.into_iter()
            .map(|k| async {
                let allowlist = AllowDynamic::with_nodes(pubkeys.clone());
                let static_discovery = MemoryLookup::new();
                let endpoint = Endpoint::builder()
                    .secret_key(k)
                    .clear_address_lookup()
                    .address_lookup(static_discovery.clone())
                    .bind()
                    .await?;
                let gossip = Gossip::builder().spawn(endpoint.clone());

                let allowlisted_gossip = AccessLimit::new(gossip.clone(), move |endpoint_id| {
                    allowlist.allowed(endpoint_id)
                });
                let router = Arc::new(
                    Router::builder(endpoint.clone())
                        .accept(iroh_gossip::ALPN, allowlisted_gossip)
                        .spawn(),
                );

                Ok((gossip.clone(), router, static_discovery))
            })
            .collect::<Vec<_>>(),
    )
    .await
    .into_iter()
    .collect::<anyhow::Result<Vec<_>>>()?;

    // Set up gossip subscriptions for all routers
    let mut subscriptions = Vec::new();
    for (i, (gossip, router, static_discovery)) in routers.iter().enumerate() {
        for (_, router, _) in routers.iter() {
            static_discovery.add_endpoint_info(router.endpoint().addr());
        }
        let mut sub = gossip
            .subscribe(
                gossip_topic,
                pubkeys
                    .iter()
                    .filter(|k| **k != router.endpoint().id())
                    .cloned()
                    .collect(),
            )
            .await?;
        println!("subscribing {i} ({}) to topic..", router.endpoint().id());

        subscriptions.push(async move {
            if i < N_ALLOWED as usize {
                println!(
                    "waiting for {i} ({}) to get at least 1 peer..",
                    router.endpoint().id()
                );
                sub.joined().await.unwrap();
                // long delay to ensure gossip is fully connected.
                // if we don't wait until we have a fully connected gossip, then we could broadcast while we only had unidirectional neighbor connections:
                // confirming a join takes one trip, so we can end in this situation when broadcasting starts:
                // a: neighbors = [b]
                // b: neighbors = [c]
                // c: neighbors = [b]
                // now c broadcasts, sends to b, and b drops the message because it does not have further neighbors
                // in a very short time after, it will receive the neighbor message from a, but too late, because iroh-gossip does not forward messages received before a join

                tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                println!("gossip connections {i} ready");
            }
            let (gossip_tx, gossip_rx) = sub.split();
            (gossip_tx, gossip_rx)
        });
    }

    println!("waiting for gossip connections..");
    let mut subscriptions = join_all(subscriptions).await;
    println!("all gossip connections set up.");

    // Send messages from all clients
    for (i, (gossip_tx, _)) in subscriptions.iter_mut().enumerate() {
        let message = format!("Message from client {i}");
        println!("broadcasting {message}");
        gossip_tx.broadcast(message.into()).await?;
    }

    // Wait for messages to propagate
    println!("checking for recv'd messages..");

    // Check received messages
    let mut tasks = vec![];
    for (i, (_, mut gossip_rx)) in subscriptions.into_iter().enumerate() {
        tasks.push(tokio::spawn(async move {
            let mut received_messages = Vec::new();
            tokio::time::timeout(Duration::from_millis(200), async {
                while let Some(Ok(msg)) = gossip_rx.next().await {
                    if let Event::Received(Message { content, .. }) = msg {
                        let message =
                            String::from_utf8(content.to_vec()).expect("non-utf8 message");

                        received_messages.push(message);
                    } else if let Event::Lagged = msg {
                        panic!("lagged..");
                    }
                }
            })
            .await
            .ok();

            // Verify that messages from non-allowed clients (i > N_ALLOWED) are not received
            for message in &received_messages {
                let sender_id = message
                    .strip_prefix("Message from client ")
                    .and_then(|n| n.parse::<u8>().ok())
                    .expect("Invalid message format");

                assert!(
                    sender_id < N_ALLOWED,
                    "Router {i} received message from non-allowed client {sender_id}"
                );
            }

            // Verify that all messages from allowed clients are received
            if i < N_ALLOWED as usize {
                assert_eq!(
                    received_messages.len(),
                    N_ALLOWED as usize - 1, // -1 because we're one of them!
                    "Router {i} didn't receive all allowed messages. only saw {received_messages:?}"
                );
                println!("Router {i} received all messages");
            }
        }));
    }
    for task in tasks {
        task.await.expect("panicked");
    }

    info!("all good!");
    Ok(())
}
