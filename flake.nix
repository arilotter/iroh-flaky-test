{
  description = "iroh-tests - Rust project with checks";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    {
      nixpkgs,
      flake-utils,
      rust-overlay,
      ...
    }:
    flake-utils.lib.eachDefaultSystem (
      system:
      let
        overlays = [ (import rust-overlay) ];
        pkgs = import nixpkgs {
          inherit system overlays;
        };

        rustToolchain = pkgs.rust-bin.stable.latest.default.override {
          extensions = [
            "rust-src"
            "rust-analyzer"
          ];
        };

        rustPlatform = pkgs.makeRustPlatform {
          cargo = rustToolchain;
          rustc = rustToolchain;
        };

        iroh-tests =
          with pkgs;
          rustPlatform.buildRustPackage {
            pname = "iroh-tests";
            version = "0.1.0";
            src = ./.;

            cargoLock.lockFile = ./Cargo.lock;

            nativeBuildInputs = [
              pkg-config
            ];

            buildInputs = [
              openssl
            ]
            ++ lib.optionals stdenv.isDarwin [
              darwin.apple_sdk.frameworks.Security
              darwin.apple_sdk.frameworks.SystemConfiguration
            ];
          };

      in
      {
        checks = {
          run-binary =
            pkgs.runCommand "iroh-tests-check"
              {
                buildInputs = [ iroh-tests ];
              }
              ''
                for i in {1..1000}; do
                  echo "Iteration $i";
                  ${iroh-tests}/bin/iroh-tests || exit 1
                done

                mkdir -p $out
                echo "ok!" > $out/result
              '';
        };

        devShells.default = pkgs.mkShell {
          buildInputsFrom = [ iroh-tests ];
          buildInputs = with pkgs; [
            cargo-watch
            rust-analyzer
          ];
        };
      }
    );
}
