{
  description = "Faithful 1-to-N TCP/Serial Multiplexer, Virtual Replay Queue, and RBAC Proxy for MeshCore companion radios";

  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixpkgs-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs =
    {
      self,
      nixpkgs,
      flake-utils,
    }:
    flake-utils.lib.eachDefaultSystem (
      system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
        version = "0.1.0";
      in
      rec {
        packages = rec {
          meshcore-proxy = pkgs.buildGoModule {
            pname = "meshcore-proxy";
            inherit version;
            src = ./.;
            vendorHash = null;

            subPackages = [
              "cmd/meshcore-proxy"
              "cmd/mock-radio"
            ];

            ldflags = [
              "-s"
              "-w"
              "-X main.Version=${version}"
            ];

            meta = with pkgs.lib; {
              description = "TCP/Serial Multiplexer, Virtual Message Replay Queue, and RBAC Proxy for MeshCore radios";
              homepage = "https://github.com/mhutchinson/meshcore-proxy";
              license = licenses.asl20;
              platforms = platforms.unix;
              mainProgram = "meshcore-proxy";
            };
          };

          default = meshcore-proxy;
        };

        devShells.default = pkgs.mkShell {
          packages = with pkgs; [
            go
            just
            golangci-lint
          ];
        };

        checks = {
          build = packages.meshcore-proxy;
          test = pkgs.runCommand "meshcore-proxy-tests" {
            nativeBuildInputs = [
              pkgs.go
              pkgs.stdenv.cc
            ];
          } ''
            export HOME=$TMPDIR
            export GOPATH=$TMPDIR/go
            export GOCACHE=$TMPDIR/cache
            mkdir -p $TMPDIR/src
            cd $TMPDIR/src
            cp -r ${./.}/* .
            go vet ./...
            go test -race ./...
            mkdir -p $out && touch $out/success
          '';
        };
      }
    );
}
