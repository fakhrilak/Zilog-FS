# Zilog-FS di Kubernetes

```bash
# 1. build & push image (dari root repo)
docker build -f deploy/Dockerfile -t REGISTRY/zilog-fs:latest . && docker push REGISTRY/zilog-fs:latest
#    lalu ganti `image:` di master.yaml & worker.yaml

# 2. ganti token di secret.yaml (openssl rand -hex 24), lalu:
kubectl apply -k deploy/k8s

# 3. cek: worker otomatis join ke master
kubectl -n zilog-fs get pods
kubectl -n zilog-fs exec zilog-master-0 -- zilog-fs --config /var/lib/zilog-fs/zilog-fs.toml status

# 4. pakai sebagai volume RWX: lihat nfs-volume-example.yaml
```

Catatan:
- Master: 1 replica (single-writer). State (config, meta, edits, epoch) di PVC `state`.
- Worker: StatefulSet; tiap pod punya PVC `data` dan DNS stabil `zilog-worker-N.zilog-worker`.
  Jumlah worker harus >= replication factor (default 2).
- NFS: v3, port 2049 di Service `zilog-master`; gunakan mount option `hard,nolock`.
- Belum diuji di cluster nyata (tidak ada docker/kubectl di mesin dev); mohon dicoba dan laporkan error.
