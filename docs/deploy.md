# Deploying the long run

One small DigitalOcean droplet in New York runs the service in Docker with `restart: unless-stopped`. Code goes up with `rsync`, data comes back with `rsync`, and no GitHub repo is needed for the run.

Cost: Basic droplet, 2 GB RAM / 1 vCPU / 50 GB SSD, $12/month, paid from the GitHub Student Pack DigitalOcean credit.

## 1. One-time setup on DigitalOcean

1. **Redeem the credit.** Go to the GitHub Student Developer Pack, open the DigitalOcean offer and follow its link while signed in to DigitalOcean. Check **Billing → Credits** shows the balance. DigitalOcean may still ask for a card or PayPal; the credit is used first.
2. **Add an SSH key.** On this laptop, if `~/.ssh/id_ed25519.pub` doesn't exist, create one:
   ```bash
   ssh-keygen -t ed25519
   ```
   In DigitalOcean: **Settings → Security → Add SSH Key**, and paste the contents of `~/.ssh/id_ed25519.pub`.
3. **Create the droplet.** **Create → Droplets**:
   - Region: **New York (NYC3)**
   - Image: **Ubuntu 24.04 (LTS) x64**
   - Size: **Basic → Regular → $12/mo (2 GB / 1 CPU / 50 GB SSD)**
   - Authentication: **SSH key** (the one from step 2), not a password
   - Enable the free **Monitoring** agent (CPU, memory and disk graphs). Leave backups off; they cost extra and the data is re-derivable from what you pull back.
   - Hostname: `feednorm`
4. **Firewall.** **Networking → Firewalls → Create**: inbound **SSH (22)** only, from your IP if you have a stable one; outbound left as all. Apply it to the droplet. The service makes only outbound connections.

## 2. Prepare the droplet (once)

From the laptop, using the droplet's IP:

```bash
ssh root@DROPLET_IP
```

On the droplet:

```bash
apt-get update && apt-get install -y docker.io docker-compose-v2 chrony
systemctl enable --now docker

adduser --disabled-password --gecos "" deploy
usermod -aG docker deploy
mkdir -p /home/deploy/.ssh && cp ~/.ssh/authorized_keys /home/deploy/.ssh/
chown -R deploy:deploy /home/deploy/.ssh
id deploy    # expect uid=1000
docker compose version    # needs 2.24+ for the optional .env in docker-compose.yml
```

`deploy` only needs the docker group, so it gets no sudo; admin work stays with `root`. The container runs as uid 1000, so `deploy` must be uid 1000 to own `~/feednorm/data`. If `id` shows anything else, run `chown -R 1000:1000 ~deploy/feednorm/data` after the first deploy.

**Clock (chrony on Google's time servers).** Google smears leap seconds, so don't mix its servers with ones that don't:

```bash
sed -i 's/^pool /# pool /; s/^server /# server /' /etc/chrony/chrony.conf
echo "server time.google.com iburst" >> /etc/chrony/chrony.conf
systemctl restart chrony
chronyc tracking    # "System time" should settle to well under a millisecond
```

Ubuntu applies security updates on its own and doesn't reboot by itself. If the droplet does reboot, Docker starts on boot and `unless-stopped` brings the container back.

## 3. Health alerts (healthchecks.io, free)

1. Sign up at healthchecks.io and create a check named `feednorm`: **period 5 minutes, grace 10 minutes**. Email alerts go to your signup address by default.
2. Copy the check's ping URL. On the droplet, as `deploy`:
   ```bash
   mkdir -p ~/feednorm && echo "HC_PING_URL=<paste the ping URL>" > ~/feednorm/.env
   chmod 600 ~/feednorm/.env
   ```
The service pings every 5 minutes while healthy. It pings `/fail` with the reason when a venue has been silent for over 5 minutes or the disk passes 80%. If pings stop altogether (process, container or VM down), healthchecks.io alerts after the grace period.

## 4. Deploy and run (from the laptop)

```bash
make deploy DROPLET=deploy@DROPLET_IP
```

This copies the code (never `data/`, `.env` or `.git`), builds the image on the droplet with the current git SHA baked in, and starts the container. Redeploying is the same command. The restart is recorded in the raw log as a disconnect and reconnect.

Check it after a couple of minutes (stats rows are written every 60 s):

```bash
make remote-status DROPLET=deploy@DROPLET_IP
```

```bash
make remote-logs DROPLET=deploy@DROPLET_IP
```

Each venue should show a non-zero msgs/s and `last msg` under a few seconds. Then check that healthchecks.io shows the check as up.

## 5. During the run

- `make remote-status` once a day: message rates, reconnects, `raw today`, disk use. Expect about 1.7 GB of raw log per day.
- Don't redeploy casually. Each redeploy is a real gap in the live data, though it's logged and replay handles it.

## 6. Pulling data back

```bash
make pull-data DROPLET=deploy@DROPLET_IP
```

This copies the droplet's `data/` into `data/live/` here (incrementally; safe to repeat).

## 7. After the run

Stop the service (`ssh deploy@DROPLET_IP "cd feednorm && docker compose down"`), pull the data one last time, then destroy the droplet in the DigitalOcean console so it stops using credit.
