# Kubernetes deployment

The generic deployment runs one controller instance, mounts declarative policy through a ConfigMap, reads cross-cluster kubeconfigs from a Secret, and stores traces and guard state on a persistent volume.

## 1. Build and publish an image

```bash
docker build -t ghcr.io/<owner>/rule-based-multicluster-orchestrator:0.1.0 .
docker push ghcr.io/<owner>/rule-based-multicluster-orchestrator:0.1.0
```

The Dockerfile accepts `KUBECTL_VERSION` and uses the build platform architecture:

```bash
docker build \
  --build-arg KUBECTL_VERSION=v1.35.5 \
  -t ghcr.io/<owner>/rule-based-multicluster-orchestrator:0.1.0 .
```

## 2. Create the kubeconfig Secret

Use kubeconfigs scoped to the actions you intend to enable. Never commit them.

```bash
kubectl apply -f deploy/kubernetes/00-namespace.yaml
kubectl -n rule-based-orchestrator create secret generic orchestrator-kubeconfigs \
  --from-file=edge.yaml=/secure/path/edge.yaml \
  --from-file=fog.yaml=/secure/path/fog.yaml \
  --from-file=cloud.yaml=/secure/path/cloud.yaml \
  --from-file=karmada.yaml=/secure/path/karmada.yaml
```

## 3. Adapt configuration

Edit `config.k8s.yaml` for the Prometheus Service, cluster names, workload objects, metric labels, and placement policies. Keep both the loop and actuation disabled for the first deployment.

## 4. Deploy

```bash
IMAGE=ghcr.io/<owner>/rule-based-multicluster-orchestrator:0.1.0 \
  ./deploy/kubernetes/deploy.sh
```

Then expose the trace viewer locally:

```bash
kubectl -n rule-based-orchestrator port-forward service/rule-based-orchestrator 8090:8090
```

## 5. Commission in stages

1. Viewer only: confirm the process, persistence, and web interface.
2. Shadow mode: set `auto.loop_enabled: true`, retain `actuation_enabled: false`, redeploy, and inspect several complete cycles.
3. Real actuation: enable it only after checking metric freshness, rule evidence, destination eligibility, command permissions, guard transitions, and rollback procedures.

The deployment does not use `hostNetwork`. If the direct pod-IP probe must traverse a network path unavailable to normal pods, provide that routing explicitly or review the security implications before enabling `hostNetwork`.
