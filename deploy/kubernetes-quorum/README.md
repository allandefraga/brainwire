# Three voters on Kubernetes

**Experimental, and not run on a cluster.** The manifest was rendered and its parts were checked
(`deploy/check_auth_profiles.py`); the same variables run in three containers in
`crates/server/tests/quorum_containers.py`. Try it with data you can lose. What three voters do and
do not do is in [the quorum guide](../../docs/quorum-replication.md#what-is-not-covered). It needs
an image newer than v0.45.0.

It inherits the image, the login Secret and the retained volumes of `kubernetes-public-release`, and
adds:

- three pods, each on a machine of its own: with fewer than three nodes a pod stays pending;
- a disruption budget that lets one voter go at a time;
- settings from a ConfigMap, and the voter's number from the name of its pod;
- a port between the pods (19000), with mutual TLS and a token.

## Start it

1. Create the `brainwire-auth` Secret: [protected setup](../../docs/protected-containers.md).
2. Create the `brainwire-peers` Secret. The certificate, from an authority of your own, is for
   server and client use and names `brainwire-0.brainwire`, `brainwire-1.brainwire` and
   `brainwire-2.brainwire`:

   ```sh
   openssl rand -hex 32 > token
   kubectl create secret generic brainwire-peers -n NAMESPACE \
     --from-file=token --from-file=tls.crt --from-file=tls.key --from-file=ca.crt
   ```

3. Apply it. Each pod waits in its `provision` step, because nobody but you knows whether an empty
   volume is a new voter or one that lost its disk:

   ```sh
   kubectl apply -n NAMESPACE -k deploy/kubernetes-quorum
   for i in 0 1 2; do
     kubectl exec -n NAMESPACE brainwire-$i -c provision -- brainwire cluster provision
   done
   ```

4. When the three pods are ready, create the graphs, once. `schemas.json` maps each graph to its
   ontology:

   ```sh
   kubectl exec -i -n NAMESPACE brainwire-0 -c brainwire -- \
     brainwire cluster init --schemas /dev/stdin --request-id init-1 < schemas.json
   kubectl exec -n NAMESPACE brainwire-0 -c brainwire -- brainwire status
   ```

Clients of the same namespace use `neo4j://brainwire:7687`; the voters name the leader. For other
namespaces, put full names after the slashes of `BRAINWIRE_QUORUM_PEERS`.

## Later

- **A voter lost its volume.** Its pod waits in `provision` again. Never provision it a second
  time; copy the leader:
  `kubectl exec brainwire-N -c provision -- brainwire cluster replace`.
- **A setting changes.** Edit the ConfigMap in `kustomization.yaml` and apply: the pods restart one
  at a time, each when the one before is ready.
- **A new version.** Voters of different versions together were not tested, so do not let the pods
  restart in turn: `kubectl scale statefulset brainwire --replicas=0`, wait until they are gone,
  then apply. See [upgrade](../../docs/quorum-replication.md#upgrade).
- Do not change the number of replicas otherwise: there are always three voters.
