# Deploying the long run

One small Azure VM in West US 2 runs the service in Docker with `restart: unless-stopped`. Code goes up with `rsync`, data comes back with `rsync`, and no GitHub repo is needed for the run.

Cost: a Standard_B2as_v2 VM (2 vCPU, 8 GiB, $0.0752/hour) with a 64 GiB Standard SSD and a static public IP comes to roughly $38 for a 17-day run, paid from the $100 Azure for Students credit (no card). Outbound data up to 100 GB a month is free, which covers pulling the data back.

## 1. One-time setup on Azure

1. **Activate the credit.** Sign up at azure.microsoft.com/free/students with your school email. The portal then shows an **Azure for Students** subscription under **Subscriptions**.
2. **SSH key.** On this laptop, if `~/.ssh/id_ed25519.pub` doesn't exist, create one with `ssh-keygen -t ed25519`. Print the public half to paste into Azure:
   ```bash
   cat ~/.ssh/id_ed25519.pub
   ```
3. **Create the VM.** In the portal: **Virtual machines → Create → Azure virtual machine**.
   - **Basics**
     - Subscription: **Azure for Students**. Resource group: **Create new → `feednorm`**
     - Virtual machine name: `feednorm`
     - Region: **(US) West US 2**. Student subscriptions only allow a few regions, and each region only some sizes. For this subscription the policy allowed Belgium Central, Canada Central, West US, France Central and West US 2, and only West US 2 offered a usable size. East US failed at Create with `RequestDisallowedByAzure`; the size picker does not check the region policy. List the allowed regions in Cloud Shell with `az policy assignment list --query "[].parameters.listOfAllowedLocations.value[]" -o tsv`.
     - Availability options: **No infrastructure redundancy required**. Security type: **Standard**.
     - Security type: **Trusted launch** (the default) is fine.
     - Image: **Ubuntu Server 24.04 LTS - x64 Gen2**
     - Size: **Standard_B2as_v2** (2 vCPU, 8 GiB). Standard_B2s or B2ms are fine substitutes if offered.
     - Authentication type: **SSH public key**. Username: **`deploy`**. SSH public key source: **Use existing public key**, and paste the line from step 2.
     - Public inbound ports: **Allow selected ports → SSH (22)**
   - **Disks**: OS disk size **64 GiB**, type **Standard SSD (locally-redundant storage)**. The default 30 GiB is too small for about 29 GB of raw log.
   - **Networking**: leave the defaults (new virtual network, new public IP). Tick **Delete public IP and NIC when VM is deleted**. Create a new network security group (`feednorm-nsg`) whose only SSH rule allows TCP/22 from your laptop's public IP (`curl -s https://checkip.amazonaws.com`), and delete the default allow-SSH-from-Any rule. When your IP changes (another Wi-Fi), SSH times out; edit the rule's source under **VM → Networking → Network settings**.
   - **Management**: make sure **Enable auto-shutdown is unticked**. A nightly shutdown would cut hours out of the run.
   - **Monitoring**: leave the defaults. The VM's **Metrics** tab shows CPU, disk and **CPU Credits Remaining** without extra setup.
   - **Review + create → Create.** When it finishes, copy the **Public IP address** from the VM's overview page.

The admin user is named `deploy` on purpose. It is the first user on the image, so it gets uid 1000, the uid the container runs as, and owns `~/feednorm/data` with no extra `chown`.

**Why a B-series size:** it is burstable and banks CPU credits while below its baseline. Capture-only uses far less than the baseline. The full pipeline (Phase 3.5) may not, so check **CPU Credits Remaining** at that checkpoint. If credits are trending to zero, resize to a non-burstable size during that redeploy, which already restarts the service.

## 2. Prepare the VM (once)

```bash
ssh deploy@VM_IP
```

On the VM:

```bash
sudo apt-get update && sudo apt-get install -y docker.io docker-compose-v2
sudo systemctl enable --now docker
sudo usermod -aG docker deploy
echo "PermitRootLogin no" | sudo tee /etc/ssh/sshd_config.d/10-no-root.conf
sudo systemctl reload ssh
exit
```

Log back in so the docker group applies, then check:

```bash
ssh deploy@VM_IP
id                        # expect uid=1000(deploy) and docker in the groups
docker compose version    # needs 2.24+ for the optional .env in docker-compose.yml
chronyc sources           # expect a PHC0 line marked with *
```

**Clock.** Azure's Ubuntu images run chrony against the Hyper-V host clock (`PHC0`, `/dev/ptp_hyperv`), which Microsoft keeps on its own time servers. Leave it as it is. The service still measures its offset against time.google.com every hour, so the lag error bar comes from an independent server rather than from the clock it's synced to.

Ubuntu applies security updates on its own and doesn't reboot by itself. If the VM does reboot, Docker starts on boot and `unless-stopped` brings the container back.

## 3. Health alerts (healthchecks.io, free)

1. Sign up at healthchecks.io and create a check named `feednorm`: **period 5 minutes, grace 10 minutes**. Email alerts go to your signup address by default.
2. Copy the check's ping URL. On the VM:
   ```bash
   mkdir -p ~/feednorm && echo "HC_PING_URL=<paste the ping URL>" > ~/feednorm/.env
   chmod 600 ~/feednorm/.env
   ```
The service pings every 5 minutes while healthy. It pings `/fail` with the reason when a venue has been silent for over 5 minutes or the disk passes 80%. If pings stop altogether (process, container or VM down), healthchecks.io alerts after the grace period.

## 4. Deploy and run (from the laptop)

```bash
make deploy HOST=deploy@VM_IP
```

This copies the code (never `data/`, `.env` or `.git`), builds the image on the VM with the current git SHA baked in, and starts the container. Redeploying is the same command. The restart is recorded in the raw log as a disconnect and reconnect.

Check it after a couple of minutes (stats rows are written every 60 s):

```bash
make remote-status HOST=deploy@VM_IP
```

```bash
make remote-logs HOST=deploy@VM_IP
```

Each venue should show a non-zero msgs/s and `last msg` under a few seconds. Then check that healthchecks.io shows the check as up.

## 5. During the run

- `make remote-status` once a day: message rates, reconnects, `raw today`, disk use. Expect about 1.7 GB of raw log per day.
- Check **Cost Management → Cost analysis** for the subscription once in a while; the spend should track roughly $2.20 a day.
- Don't redeploy casually. Each redeploy is a real gap in the live data, though it's logged and replay handles it.

## 6. Pulling data back

```bash
make pull-data HOST=deploy@VM_IP
```

This copies the VM's `data/` into `data/live/` here (incrementally; safe to repeat).

## 7. After the run

Stop the service (`ssh deploy@VM_IP "cd feednorm && docker compose down"`) and pull the data one last time. Then delete the **`feednorm` resource group** in the portal, which removes the VM, disk, IP and network together. A stopped VM still bills for its disk and IP.
