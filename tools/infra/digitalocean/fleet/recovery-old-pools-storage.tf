# The Orchard and Sapling recovery publisher on the coordinator keeps its journals and
# tables here, mounted at /srv/recovery-old-pools, so they can't fill the system disk.
resource "digitalocean_volume" "recovery_old_pools" {
  region                  = var.region
  name                    = "wallet-pir-recovery-old-pools"
  size                    = 100
  initial_filesystem_type = "xfs"
  description             = "Orchard and Sapling recovery journals and published tables"

  lifecycle {
    prevent_destroy = true
  }
}

resource "digitalocean_volume_attachment" "recovery_old_pools" {
  droplet_id = digitalocean_droplet.coordinator.id
  volume_id  = digitalocean_volume.recovery_old_pools.id
}

resource "digitalocean_project_resources" "recovery_old_pools_storage" {
  project   = var.wallet_pir_project_id
  resources = [digitalocean_volume.recovery_old_pools.urn]
}
