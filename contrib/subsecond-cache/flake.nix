#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
{
  description = "Traffic Server millisecond cache freshness experiment";

  # A nixpkgs with a Traffic Server 10 recipe; nixpkgs itself packages 9.
  inputs.nixpkgs.url = "github:randomizedcoder/nixpkgs/d55bcb9870a41c014c250eee92d5bb45066f2910";

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" ];
      each = f: nixpkgs.lib.genAttrs systems (system: f (perSystem system));
      perSystem = system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
          # The commit this work branches from.
          revision = "8ea65cd31e9b47b5a8e06c9a2e4c7e4d988c6754";
          build = name: src:
            pkgs.trafficserver10.overrideAttrs (old: {
              pname = name;
              version = "experiment";
              inherit src;
              patches = [ ];
              doInstallCheck = false;
            });
          patched = build "trafficserver-fine" ../..;
          baseline = build "trafficserver-baseline" (builtins.fetchGit {
            url = "https://github.com/randomizedcoder/trafficserver.git";
            rev = revision;
          });
          tools = [ pkgs.python3 pkgs.ffmpeg-headless pkgs.wrk pkgs.nginx pkgs.util-linux ];
          script = name: file: arguments:
            pkgs.writeShellApplication {
              inherit name;
              runtimeInputs = tools;
              text = ''
                exec python3 ${file} ${arguments} "$@"
              '';
            };
          common = "--ats ${patched} --baseline ${baseline}";
          origin = "--nginx ${pkgs.nginx}/bin/nginx";
          app = package: {
            type = "app";
            program = "${package}/bin/${package.name}";
          };
        in {
          inherit pkgs patched baseline;
          apps = {
            # The tests directory travels with the scripts: they import the server helper from it.
            demo = app (script "demo" "${./.}/workload.py" "demo ${common} ${origin}");
            bench = app (script "bench" "${./.}/workload.py" "bench ${common} ${origin}");
            dates = app (script "dates" "${./.}/workload.py" "dates ${common} ${origin}");
            layers = app (script "layers" "${./.}/layers.py" "--ats ${patched} ${origin}");
            integration = app (script "integration" "${./.}/tests/integration.py" common);
          };
        };
    in {
      packages = each (p: {
        default = p.patched;
        inherit (p) baseline;
      });
      apps = each (p: p.apps);
      devShells = each (p: {
        # Everything the recipe builds with, plus what the scripts run, for working in the tree.
        default = p.pkgs.mkShell {
          inputsFrom = [ p.patched ];
          packages = with p.pkgs; [ python3 ffmpeg-headless wrk nginx util-linux ];
        };
      });
    };
}
