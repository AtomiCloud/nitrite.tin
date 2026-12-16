{ pkgs, packages }:
with packages;
{
  system = [
    gcc
    coreutils
    sd
    bash
    findutils
    jq
    yq-go
  ];

  dev = [
    skopeo
    kubeconform
    pls
    git
    air
    doppler
    oapi-codegen
    curl
  ];

  infra = [
    helm
    kubectl
    docker
    k3d
    tilt
    mirrord
  ];

  main = [
    go
    infisical
  ];

  lint = [
    # core
    treefmt
    hadolint
    gitlint
    shellcheck
    actionlint
    helm-docs
    sg
    golangci-lint
  ];

  ci = [
    pls
    git
    helm
    skopeo
    kubeconform
  ];

  releaser = [
    npm
    sg
    helm
  ];

}

