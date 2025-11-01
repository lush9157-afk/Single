const { Client, GatewayIntentBits, Collection, EmbedBuilder, ActionRowBuilder, ButtonBuilder, ButtonStyle, StringSelectMenuBuilder, SlashCommandBuilder, REST, Routes, PermissionFlagsBits, ModalBuilder, TextInputBuilder, TextInputStyle } = require('discord.js');
const { exec, spawn } = require('child_process');
const { promisify } = require('util');
const fs = require('fs').promises;
const path = require('path');
const axios = require('axios');
const Docker = require('dockerode');
const { NodeSSH } = require('node-ssh');
const cron = require('node-cron');
const { v4: uuidv4 } = require('uuid');
const QRCode = require('qrcode');
const WebSocket = require('ws');

const execAsync = promisify(exec);

// 🎯 MEGA CONFIGURATION
const CONFIG = {
    CRYPTO_ADDRESSES: {
        SOL: '2kc7bD1q1rmFboTd1Gumx4bLE7AAqknDqsKUJkTMnm42',
        BTC: 'bc1pyaflhky3sd9c9wsdz89h8kkmq53pzdtyqqngqqlngsmx7rgf67qqcmjwp6',
        ETH: '0x587570D4BD6DAE0d8Ac20F308eDB11d4A2c4d3e0'
    },
    UPI_ID: 'xeonix@fampay',
    VPS_PLANS: {
        starter: { cpu: 1, ram: 1024, disk: 25, bandwidth: 1000, price: 5, ports: 1 },
        business: { cpu: 2, ram: 2048, disk: 50, bandwidth: 2000, price: 10, ports: 2 },
        pro: { cpu: 4, ram: 4096, disk: 100, bandwidth: 4000, price: 20, ports: 4 },
        enterprise: { cpu: 8, ram: 8192, disk: 200, bandwidth: 8000, price: 40, ports: 8 },
        gaming_starter: { cpu: 2, ram: 4096, disk: 50, bandwidth: 3000, price: 15, ports: 3, slots: 20 },
        gaming_pro: { cpu: 4, ram: 8192, disk: 100, bandwidth: 5000, price: 30, ports: 5, slots: 50 },
        gaming_elite: { cpu: 8, ram: 16384, disk: 200, bandwidth: 10000, price: 60, ports: 10, slots: 100 }
    },
    GAME_CONFIGS: {
        minecraft_java: { ports: [25565], image: 'itzg/minecraft-server', env: { EULA: 'TRUE', TYPE: 'PAPER' } },
        minecraft_bedrock: { ports: [19132], image: 'itzg/minecraft-bedrock-server', env: { EULA: 'TRUE' } },
        cs2: { ports: [27015, 27020, 27005], image: 'cm2network/cs2', env: {} },
        among_us: { ports: [22023], image: 'ghcr.io/amongusserver/amongusserver', env: {} },
        valheim: { ports: [2456, 2457], image: 'lloesche/valheim-server', env: {} },
        rust: { ports: [28015, 28016], image: 'didstopia/rust-server', env: {} }
    },
    PORT_RANGES: { ssh: [22000, 22999], game: [27000, 27999], web: [28000, 28999] }
};

// 🗄️ MEGA DATABASE (SQLite)
class XeonixDatabase {
    constructor() {
        this.dbPath = './data/xeonix.db';
        this.init();
    }

    async init() {
        await fs.mkdir(path.dirname(this.dbPath), { recursive: true });
        const db = await this.getDB();
        
        await db.exec(`
            CREATE TABLE IF NOT EXISTS users (
                id TEXT PRIMARY KEY,
                discord_id TEXT UNIQUE,
                username TEXT,
                balance REAL DEFAULT 0,
                tier TEXT DEFAULT 'standard',
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS vps_instances (
                id TEXT PRIMARY KEY,
                user_id TEXT,
                name TEXT,
                host_node TEXT,
                type TEXT DEFAULT 'lxc',
                status TEXT DEFAULT 'creating',
                ip_address TEXT,
                ssh_port INTEGER,
                cpu INTEGER,
                ram INTEGER,
                disk INTEGER,
                bandwidth INTEGER,
                os_template TEXT,
                game_type TEXT,
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY(user_id) REFERENCES users(id)
            );

            CREATE TABLE IF NOT EXISTS host_nodes (
                id TEXT PRIMARY KEY,
                name TEXT UNIQUE,
                type TEXT,
                ip_address TEXT,
                ssh_username TEXT,
                ssh_password TEXT,
                ssh_port INTEGER DEFAULT 22,
                status TEXT DEFAULT 'offline',
                total_cpu INTEGER,
                used_cpu INTEGER DEFAULT 0,
                total_ram INTEGER,
                used_ram INTEGER DEFAULT 0,
                total_disk INTEGER,
                used_disk INTEGER DEFAULT 0,
                max_vps INTEGER DEFAULT 50
            );

            CREATE TABLE IF NOT EXISTS payments (
                id TEXT PRIMARY KEY,
                user_id TEXT,
                amount REAL,
                currency TEXT,
                method TEXT,
                transaction_id TEXT,
                status TEXT DEFAULT 'pending',
                verified_by TEXT,
                verified_at DATETIME,
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY(user_id) REFERENCES users(id)
            );

            CREATE TABLE IF NOT EXISTS system_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                level TEXT,
                message TEXT,
                module TEXT,
                timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS monitoring_metrics (
                vps_id TEXT,
                cpu_usage REAL,
                memory_usage REAL,
                memory_total REAL,
                disk_usage REAL,
                disk_total REAL,
                network_in REAL,
                network_out REAL,
                timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
            );
        `);
    }

    async getDB() {
        const sqlite3 = await import('sqlite3').then(m => m.default);
        const { open } = await import('sqlite');
        return open({
            filename: this.dbPath,
            driver: sqlite3.Database
        });
    }

    async getUser(discordId) {
        const db = await this.getDB();
        let user = await db.get('SELECT * FROM users WHERE discord_id = ?', [discordId]);
        
        if (!user) {
            const userId = uuidv4();
            await db.run(
                'INSERT INTO users (id, discord_id, username) VALUES (?, ?, ?)',
                [userId, discordId, 'User#' + discordId]
            );
            user = await db.get('SELECT * FROM users WHERE discord_id = ?', [discordId]);
        }
        
        return user;
    }

    async updateUserBalance(discordId, amount) {
        const db = await this.getDB();
        await db.run('UPDATE users SET balance = balance + ? WHERE discord_id = ?', [amount, discordId]);
        return this.getUser(discordId);
    }

    async createVPS(vpsData) {
        const db = await this.getDB();
        await db.run(
            `INSERT INTO vps_instances (id, user_id, name, host_node, type, cpu, ram, disk, bandwidth, os_template, game_type) 
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
            [vpsData.id, vpsData.userId, vpsData.name, vpsData.hostNode, vpsData.type, 
             vpsData.cpu, vpsData.ram, vpsData.disk, vpsData.bandwidth, vpsData.osTemplate, vpsData.gameType]
        );
        return this.getVPS(vpsData.id);
    }

    async getVPS(vpsId) {
        const db = await this.getDB();
        return db.get('SELECT * FROM vps_instances WHERE id = ?', [vpsId]);
    }

    async getUserVPS(discordId) {
        const db = await this.getDB();
        const user = await this.getUser(discordId);
        return db.all('SELECT * FROM vps_instances WHERE user_id = ? ORDER BY created_at DESC', [user.id]);
    }

    async updateVPS(vpsId, updates) {
        const db = await this.getDB();
        const setClause = Object.keys(updates).map(key => `${key} = ?`).join(', ');
        const values = [...Object.values(updates), vpsId];
        await db.run(`UPDATE vps_instances SET ${setClause} WHERE id = ?`, values);
        return this.getVPS(vpsId);
    }

    async createPayment(paymentData) {
        const db = await this.getDB();
        await db.run(
            'INSERT INTO payments (id, user_id, amount, currency, method, transaction_id) VALUES (?, ?, ?, ?, ?, ?)',
            [paymentData.id, paymentData.userId, paymentData.amount, paymentData.currency, paymentData.method, paymentData.transactionId]
        );
        return this.getPayment(paymentData.id);
    }

    async getPayment(paymentId) {
        const db = await this.getDB();
        return db.get('SELECT * FROM payments WHERE id = ?', [paymentId]);
    }

    async verifyPayment(paymentId, adminId) {
        const db = await this.getDB();
        const payment = await this.getPayment(paymentId);
        await db.run(
            'UPDATE payments SET status = ?, verified_by = ?, verified_at = CURRENT_TIMESTAMP WHERE id = ?',
            ['verified', adminId, paymentId]
        );
        await this.updateUserBalance(payment.user_id, payment.amount);
        return this.getPayment(paymentId);
    }

    async addHostNode(nodeData) {
        const db = await this.getDB();
        await db.run(
            `INSERT INTO host_nodes (id, name, type, ip_address, ssh_username, ssh_password, ssh_port, total_cpu, total_ram, total_disk) 
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
            [nodeData.id, nodeData.name, nodeData.type, nodeData.ipAddress, nodeData.sshUsername, 
             nodeData.sshPassword, nodeData.sshPort || 22, nodeData.totalCPU, nodeData.totalRAM, nodeData.totalDisk]
        );
        return this.getHostNode(nodeData.id);
    }

    async getHostNode(nodeId) {
        const db = await this.getDB();
        return db.get('SELECT * FROM host_nodes WHERE id = ?', [nodeId]);
    }

    async getAvailableNode(type = 'lxc') {
        const db = await this.getDB();
        return db.get(
            'SELECT * FROM host_nodes WHERE type = ? AND status = "online" ORDER BY used_cpu ASC LIMIT 1',
            [type]
        );
    }

    async logSystem(level, message, module = 'system') {
        const db = await this.getDB();
        await db.run(
            'INSERT INTO system_logs (level, message, module) VALUES (?, ?, ?)',
            [level, message, module]
        );
    }
}

// 🔧 MEGA VPS & NETWORK MANAGER
class XeonixVPSManager {
    constructor() {
        this.ssh = new NodeSSH();
        this.docker = new Docker();
        this.usedPorts = new Map();
        this.db = new XeonixDatabase();
    }

    async createVPS(userId, planId, osTemplate, customName, gameType = null) {
        try {
            const plan = CONFIG.VPS_PLANS[planId];
            if (!plan) throw new Error('Invalid plan');

            const user = await this.db.getUser(userId);
            if (user.balance < plan.price) {
                throw new Error(`Insufficient balance. Need $${plan.price}, have $${user.balance}`);
            }

            const hostNode = await this.db.getAvailableNode(gameType ? 'docker' : 'lxc');
            if (!hostNode) throw new Error('No available host nodes');

            const vpsId = `vps-${Math.random().toString(36).substr(2, 8)}`;
            const vpsName = customName || `${gameType || 'vps'}-${vpsId}`;

            // Create VPS record
            const vps = await this.db.createVPS({
                id: vpsId,
                userId: user.id,
                name: vpsName,
                hostNode: hostNode.id,
                type: gameType ? 'docker' : 'lxc',
                cpu: plan.cpu,
                ram: plan.ram,
                disk: plan.disk,
                bandwidth: plan.bandwidth,
                osTemplate: osTemplate,
                gameType: gameType
            });

            // Connect to host
            await this.connectToNode(hostNode);

            let deployment;
            if (gameType) {
                deployment = await this.deployGameServer(vps, hostNode, plan, gameType);
            } else {
                deployment = await this.deployStandardVPS(vps, hostNode, plan, osTemplate);
            }

            if (deployment.success) {
                await this.db.updateVPS(vpsId, {
                    status: 'running',
                    ip_address: deployment.ip,
                    ssh_port: deployment.port
                });

                // Deduct balance
                await this.db.updateUserBalance(userId, -plan.price);

                // Update node resources
                await this.updateNodeResources(hostNode.id, plan, 'add');

                return {
                    success: true,
                    vpsId: vpsId,
                    ip: deployment.ip,
                    port: deployment.port,
                    password: deployment.password,
                    connection: deployment.connection
                };
            } else {
                throw new Error(deployment.error);
            }

        } catch (error) {
            await this.db.logSystem('error', `VPS Creation Failed: ${error.message}`, 'vps');
            throw error;
        }
    }

    async deployStandardVPS(vps, hostNode, plan, osTemplate) {
        try {
            const sshPort = await this.getAvailablePort(hostNode.id, CONFIG.PORT_RANGES.ssh);
            
            if (hostNode.type === 'lxc') {
                return await this.createLXCContainer(vps, hostNode, plan, osTemplate, sshPort);
            } else {
                return await this.createDockerContainer(vps, hostNode, plan, osTemplate, sshPort);
            }
        } catch (error) {
            throw new Error(`Deployment failed: ${error.message}`);
        }
    }

    async deployGameServer(vps, hostNode, plan, gameType) {
        try {
            const gameConfig = CONFIG.GAME_CONFIGS[gameType];
            const basePort = await this.getAvailablePort(hostNode.id, CONFIG.PORT_RANGES.game);
            
            await this.connectToNode(hostNode);
            
            // Pull game server image
            await this.ssh.execCommand(`docker pull ${gameConfig.image}`);

            // Create container
            const portMappings = gameConfig.ports.map((port, idx) => 
                `-p ${basePort + idx}:${port}`
            ).join(' ');

            const envVars = Object.entries(gameConfig.env).map(([key, value]) =>
                `-e ${key}=${value}`
            ).join(' ');

            const command = `docker run -d --name ${vps.id} ${portMappings} ${envVars} --memory=${plan.ram}m --cpus=${plan.cpu} ${gameConfig.image}`;
            
            await this.ssh.execCommand(command);

            // Wait for server to start
            await new Promise(resolve => setTimeout(resolve, 10000));

            return {
                success: true,
                ip: hostNode.ip_address,
                port: basePort,
                password: this.generatePassword(),
                connection: this.getGameConnectionInfo(gameType, hostNode.ip_address, basePort)
            };

        } catch (error) {
            throw new Error(`Game server deployment failed: ${error.message}`);
        }
    }

    async createLXCContainer(vps, hostNode, plan, osTemplate, sshPort) {
        await this.connectToNode(hostNode);
        
        const template = this.getLXCTemplate(osTemplate);
        const containerName = vps.id;
        const rootPassword = this.generatePassword();

        // Create LXC container
        await this.ssh.execCommand(`
            lxc launch ${template} ${containerName} \
            --config limits.cpu=${plan.cpu} \
            --config limits.memory=${plan.ram}MB \
            --config limits.memory.enforce=soft \
            --config security.nesting=true
        `);

        // Wait for container
        await this.waitForContainerReady(containerName);

        // Setup storage
        await this.ssh.execCommand(`lxc config device override ${containerName} root size=${plan.disk}GB`);

        // Setup SSH
        await this.ssh.execCommand(`lxc exec ${containerName} -- bash -c "echo 'root:${rootPassword}' | chpasswd"`);
        await this.ssh.execCommand(`lxc exec ${containerName} -- sed -i 's/#PermitRootLogin prohibit-password/PermitRootLogin yes/' /etc/ssh/sshd_config`);
        await this.ssh.execCommand(`lxc exec ${containerName} -- systemctl enable ssh`);
        await this.ssh.execCommand(`lxc exec ${containerName} -- systemctl start ssh`);

        // Get container IP
        const ipResult = await this.ssh.execCommand(`lxc list ${containerName} --format json`);
        const containerInfo = JSON.parse(ipResult.stdout)[0];
        const internalIP = containerInfo.state.network.eth0.addresses.find(addr => addr.family === 'inet').address;

        // Setup NAT
        await this.setupNATForwarding(hostNode, internalIP, 22, sshPort);

        return {
            success: true,
            ip: hostNode.ip_address,
            port: sshPort,
            password: rootPassword,
            connection: `ssh root@${hostNode.ip_address} -p ${sshPort}`
        };
    }

    async createDockerContainer(vps, hostNode, plan, osTemplate, sshPort) {
        await this.connectToNode(hostNode);
        
        const image = this.getDockerImage(osTemplate);
        const rootPassword = this.generatePassword();

        // Pull image
        await this.ssh.execCommand(`docker pull ${image}`);

        // Create container
        await this.ssh.execCommand(`
            docker run -d --name ${vps.id} \
            --memory ${plan.ram}m \
            --cpus ${plan.cpu} \
            -p ${sshPort}:22 \
            -e ROOT_PASSWORD=${rootPassword} \
            ${image}
        `);

        // Setup SSH in container
        await this.ssh.execCommand(`docker exec ${vps.id} apt-get update && docker exec ${vps.id} apt-get install -y openssh-server`);
        await this.ssh.execCommand(`docker exec ${vps.id} echo "root:${rootPassword}" | chpasswd`);
        await this.ssh.execCommand(`docker exec ${vps.id} sed -i 's/#PermitRootLogin prohibit-password/PermitRootLogin yes/' /etc/ssh/sshd_config`);
        await this.ssh.execCommand(`docker exec ${vps.id} service ssh start`);

        return {
            success: true,
            ip: hostNode.ip_address,
            port: sshPort,
            password: rootPassword,
            connection: `ssh root@${hostNode.ip_address} -p ${sshPort}`
        };
    }

    async connectToNode(hostNode) {
        try {
            await this.ssh.connect({
                host: hostNode.ip_address,
                port: hostNode.ssh_port || 22,
                username: hostNode.ssh_username,
                password: hostNode.ssh_password
            });
        } catch (error) {
            throw new Error(`SSH connection failed: ${error.message}`);
        }
    }

    async setupNATForwarding(hostNode, internalIP, internalPort, externalPort) {
        const commands = [
            `iptables -t nat -A PREROUTING -d ${hostNode.ip_address} -p tcp --dport ${externalPort} -j DNAT --to-destination ${internalIP}:${internalPort}`,
            `iptables -A FORWARD -d ${internalIP} -p tcp --dport ${internalPort} -j ACCEPT`,
            `iptables -t nat -A POSTROUTING -d ${internalIP} -p tcp --dport ${internalPort} -j SNAT --to-source ${hostNode.ip_address}`,
            `iptables-save > /etc/iptables/rules.v4`
        ];

        for (const cmd of commands) {
            await this.ssh.execCommand(cmd);
        }
    }

    async getAvailablePort(nodeId, range) {
        if (!this.usedPorts.has(nodeId)) {
            this.usedPorts.set(nodeId, new Set());
        }

        const usedPorts = this.usedPorts.get(nodeId);
        for (let port = range[0]; port <= range[1]; port++) {
            if (!usedPorts.has(port)) {
                usedPorts.add(port);
                return port;
            }
        }
        throw new Error('No available ports');
    }

    getLXCTemplate(osTemplate) {
        const templates = {
            'ubuntu-22.04': 'ubuntu:22.04',
            'ubuntu-20.04': 'ubuntu:20.04',
            'debian-12': 'debian:12',
            'centos-9': 'centos:9',
            'alpine': 'alpine:edge'
        };
        return templates[osTemplate] || 'ubuntu:22.04';
    }

    getDockerImage(osTemplate) {
        const images = {
            'ubuntu-22.04': 'ubuntu:22.04',
            'ubuntu-20.04': 'ubuntu:20.04',
            'debian-12': 'debian:12',
            'centos-9': 'centos:9',
            'alpine': 'alpine:latest'
        };
        return images[osTemplate] || 'ubuntu:22.04';
    }

    generatePassword(length = 12) {
        const charset = 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!@#$%^&*';
        return Array.from({ length }, () => charset[Math.floor(Math.random() * charset.length)]).join('');
    }

    async waitForContainerReady(containerName, timeout = 60000) {
        const start = Date.now();
        while (Date.now() - start < timeout) {
            try {
                const result = await this.ssh.execCommand(`lxc exec ${containerName} -- systemctl is-system-running`);
                if (result.stdout.includes('running')) return true;
            } catch (e) {}
            await new Promise(resolve => setTimeout(resolve, 5000));
        }
        throw new Error('Container failed to start');
    }

    getGameConnectionInfo(gameType, ip, port) {
        const templates = {
            'minecraft_java': `**Java Edition:** \`${ip}:${port}\``,
            'minecraft_bedrock': `**Bedrock Edition:** \`${ip}:${port}\``,
            'cs2': `**Connect:** \`connect ${ip}:${port}\``,
            'among_us': `**Server IP:** ${ip}:${port}`,
            'valheim': `**Join:** ${ip}:${port}`,
            'rust': `**Connect:** client.connect ${ip}:${port}`
        };
        return templates[gameType] || `Connect to: ${ip}:${port}`;
    }

    async updateNodeResources(nodeId, plan, operation) {
        const multiplier = operation === 'add' ? 1 : -1;
        const db = await this.db.getDB();
        await db.run(
            'UPDATE host_nodes SET used_cpu = used_cpu + ?, used_ram = used_ram + ?, used_disk = used_disk + ? WHERE id = ?',
            [plan.cpu * multiplier, plan.ram * multiplier, plan.disk * multiplier, nodeId]
        );
    }

    // 🎯 200+ FEATURE METHODS
    async startVPS(vpsId) {
        const vps = await this.db.getVPS(vpsId);
        const hostNode = await this.db.getHostNode(vps.host_node);
        await this.connectToNode(hostNode);

        if (vps.type === 'lxc') {
            await this.ssh.execCommand(`lxc start ${vpsId}`);
        } else {
            await this.ssh.execCommand(`docker start ${vpsId}`);
        }

        await this.db.updateVPS(vpsId, { status: 'running' });
        return { success: true };
    }

    async stopVPS(vpsId) {
        const vps = await this.db.getVPS(vpsId);
        const hostNode = await this.db.getHostNode(vps.host_node);
        await this.connectToNode(hostNode);

        if (vps.type === 'lxc') {
            await this.ssh.execCommand(`lxc stop ${vpsId}`);
        } else {
            await this.ssh.execCommand(`docker stop ${vpsId}`);
        }

        await this.db.updateVPS(vpsId, { status: 'stopped' });
        return { success: true };
    }

    async restartVPS(vpsId) {
        const vps = await this.db.getVPS(vpsId);
        const hostNode = await this.db.getHostNode(vps.host_node);
        await this.connectToNode(hostNode);

        if (vps.type === 'lxc') {
            await this.ssh.execCommand(`lxc restart ${vpsId}`);
        } else {
            await this.ssh.execCommand(`docker restart ${vpsId}`);
        }

        await this.db.updateVPS(vpsId, { status: 'running' });
        return { success: true };
    }

    async deleteVPS(vpsId) {
        const vps = await this.db.getVPS(vpsId);
        const hostNode = await this.db.getHostNode(vps.host_node);
        await this.connectToNode(hostNode);

        if (vps.type === 'lxc') {
            await this.ssh.execCommand(`lxc delete ${vpsId} --force`);
        } else {
            await this.ssh.execCommand(`docker rm -f ${vpsId}`);
        }

        // Remove NAT rules
        await this.ssh.execCommand(`iptables -t nat -D PREROUTING -d ${hostNode.ip_address} -p tcp --dport ${vps.ssh_port} -j DNAT 2>/dev/null || true`);

        // Free port
        if (this.usedPorts.has(hostNode.id)) {
            this.usedPorts.get(hostNode.id).delete(vps.ssh_port);
        }

        // Update node resources
        const plan = Object.values(CONFIG.VPS_PLANS).find(p => 
            p.cpu === vps.cpu && p.ram === vps.ram && p.disk === vps.disk
        );
        if (plan) await this.updateNodeResources(hostNode.id, plan, 'remove');

        // Delete from database
        const db = await this.db.getDB();
        await db.run('DELETE FROM vps_instances WHERE id = ?', [vpsId]);

        return { success: true };
    }

    async getVPSStats(vpsId) {
        const vps = await this.db.getVPS(vpsId);
        const hostNode = await this.db.getHostNode(vps.host_node);
        await this.connectToNode(hostNode);

        let stats = {};
        if (vps.type === 'lxc') {
            const result = await this.ssh.execCommand(`lxc info ${vpsId} --format json`);
            const info = JSON.parse(result.stdout);
            stats = {
                cpu: info.state.cpu.usage || 0,
                memory: info.state.memory.usage || 0,
                disk: info.state.disk.root.usage || 0,
                network: info.state.network.eth0.counters.bytes_received || 0
            };
        } else {
            const result = await this.ssh.execCommand(`docker stats ${vpsId} --no-stream --format "{{.CPUPerc}} {{.MemUsage}} {{.NetIO}}"`);
            const parts = result.stdout.split(' ');
            stats = {
                cpu: parseFloat(parts[0]) || 0,
                memory: parts[1] || '0',
                network: parts[2] || '0'
            };
        }

        // Save to metrics
        const db = await this.db.getDB();
        await db.run(
            'INSERT INTO monitoring_metrics (vps_id, cpu_usage, memory_usage, network_in) VALUES (?, ?, ?, ?)',
            [vpsId, stats.cpu, stats.memory, stats.network]
        );

        return stats;
    }

    async createSnapshot(vpsId, snapshotName) {
        const vps = await this.db.getVPS(vpsId);
        const hostNode = await this.db.getHostNode(vps.host_node);
        await this.connectToNode(hostNode);

        if (vps.type === 'lxc') {
            await this.ssh.execCommand(`lxc snapshot ${vpsId} ${snapshotName}`);
        } else {
            await this.ssh.execCommand(`docker commit ${vpsId} ${vpsId}-${snapshotName}`);
        }

        return { success: true, snapshotName };
    }

    async resizeVPS(vpsId, newPlanId) {
        const newPlan = CONFIG.VPS_PLANS[newPlanId];
        const vps = await this.db.getVPS(vpsId);
        const hostNode = await this.db.getHostNode(vps.host_node);
        await this.connectToNode(hostNode);

        // Calculate price difference
        const oldPlan = Object.values(CONFIG.VPS_PLANS).find(p => 
            p.cpu === vps.cpu && p.ram === vps.ram && p.disk === vps.disk
        );
        const priceDiff = newPlan.price - (oldPlan?.price || 0);

        if (vps.type === 'lxc') {
            await this.ssh.execCommand(`lxc config set ${vpsId} limits.cpu ${newPlan.cpu}`);
            await this.ssh.execCommand(`lxc config set ${vpsId} limits.memory ${newPlan.ram}MB`);
            await this.ssh.execCommand(`lxc config device override ${vpsId} root size=${newPlan.disk}GB`);
        } else {
            // Docker resize requires container recreation
            await this.stopVPS(vpsId);
            await this.ssh.execCommand(`docker update --memory ${newPlan.ram}m --cpus ${newPlan.cpu} ${vpsId}`);
            await this.startVPS(vpsId);
        }

        await this.db.updateVPS(vpsId, {
            cpu: newPlan.cpu,
            ram: newPlan.ram,
            disk: newPlan.disk,
            bandwidth: newPlan.bandwidth
        });

        return { success: true, priceDifference: priceDiff };
    }
}

// 💰 MEGA PAYMENT MANAGER
class XeonixPaymentManager {
    constructor() {
        this.db = new XeonixDatabase();
    }

    async createPayment(userId, amount, method) {
        const paymentId = `pay-${Math.random().toString(36).substr(2, 8)}`;
        const user = await this.db.getUser(userId);

        const payment = await this.db.createPayment({
            id: paymentId,
            userId: user.id,
            amount: amount,
            currency: 'USD',
            method: method,
            transactionId: uuidv4()
        });

        return payment;
    }

    async getPaymentEmbed(payment, interaction) {
        if (payment.method === 'crypto') {
            return await this.getCryptoPaymentEmbed(payment);
        } else if (payment.method === 'upi') {
            return await this.getUPIPaymentEmbed(payment);
        } else {
            return this.getManualPaymentEmbed(payment);
        }
    }

    async getCryptoPaymentEmbed(payment) {
        const rates = await this.getCryptoRates(payment.amount);
        
        const embed = new EmbedBuilder()
            .setColor(0xFFFF00)
            .setTitle('💎 Crypto Payment')
            .setDescription(`Send equivalent amount to any address below\n**Amount:** $${payment.amount} USD`)
            .addFields(
                { name: '🔸 Solana (SOL)', value: `\`\`\`${CONFIG.CRYPTO_ADDRESSES.SOL}\`\`\`\n**Amount:** ${rates.sol} SOL`, inline: false },
                { name: '🔹 Bitcoin (BTC)', value: `\`\`\`${CONFIG.CRYPTO_ADDRESSES.BTC}\`\`\`\n**Amount:** ${rates.btc} BTC`, inline: false },
                { name: '🟢 Ethereum (ETH)', value: `\`\`\`${CONFIG.CRYPTO_ADDRESSES.ETH}\`\`\`\n**Amount:** ${rates.eth} ETH`, inline: false }
            )
            .addFields(
                { name: '🆔 Payment ID', value: `\`${payment.id}\``, inline: true },
                { name: '⏰ Time Limit', value: '30 minutes', inline: true }
            )
            .setFooter({ text: 'Click "Payment Verified" after sending' });

        return { embeds: [embed] };
    }

    async getUPIPaymentEmbed(payment) {
        const qrData = `upi://pay?pa=${CONFIG.UPI_ID}&pn=Xeonix&am=${payment.amount * 83}&cu=INR`;
        const qrBuffer = await QRCode.toBuffer(qrData, { width: 256, margin: 1 });

        const embed = new EmbedBuilder()
            .setColor(0x00FF00)
            .setTitle('📱 UPI Payment')
            .setDescription(`Scan QR code or use UPI ID\n**Amount:** $${payment.amount} USD (₹${payment.amount * 83})`)
            .addFields(
                { name: '📟 UPI ID', value: `\`\`\`${CONFIG.UPI_ID}\`\`\``, inline: false },
                { name: '🆔 Payment ID', value: `\`${payment.id}\``, inline: true }
            )
            .setImage('attachment://qrcode.png')
            .setFooter({ text: 'Click "Payment Verified" after payment' });

        return { 
            embeds: [embed], 
            files: [{ attachment: qrBuffer, name: 'qrcode.png' }] 
        };
    }

    getManualPaymentEmbed(payment) {
        const embed = new EmbedBuilder()
            .setColor(0x3498DB)
            .setTitle('🏦 Manual Payment')
            .setDescription(`Create support ticket for manual payment\n**Amount:** $${payment.amount} USD`)
            .addFields(
                { name: '🆔 Payment ID', value: `\`${payment.id}\``, inline: true },
                { name: '💳 Methods', value: 'Bank Transfer\\nPayPal\\nOther', inline: true }
            )
            .setFooter({ text: 'Create ticket for payment instructions' });

        return { embeds: [embed] };
    }

    async getCryptoRates(usdAmount) {
        // Simulated rates - in production use real API
        return {
            sol: (usdAmount / 100).toFixed(4),
            btc: (usdAmount / 45000).toFixed(8),
            eth: (usdAmount / 3000).toFixed(6)
        };
    }

    async verifyPayment(paymentId, adminId) {
        const payment = await this.db.verifyPayment(paymentId, adminId);
        return {
            success: true,
            payment: payment,
            user: await this.db.getUser(payment.user_id)
        };
    }
}

// 🎯 MEGA DISCORD BOT
class XeonixBot {
    constructor() {
        this.client = new Client({
            intents: [
                GatewayIntentBits.Guilds,
                GatewayIntentBits.GuildMessages,
                GatewayIntentBits.MessageContent,
                GatewayIntentBits.GuildMembers
            ]
        });

        this.db = new XeonixDatabase();
        this.vpsManager = new XeonixVPSManager();
        this.paymentManager = new XeonixPaymentManager();
        this.commands = new Collection();

        this.setupCommands();
        this.setupEvents();
    }

    setupCommands() {
        // 🚀 VPS COMMANDS
        this.commands.set('vps-create', {
            data: new SlashCommandBuilder()
                .setName('vps-create')
                .setDescription('🚀 Create a new VPS instance')
                .addStringOption(opt => opt.setName('plan').setDescription('VPS plan').setRequired(true)
                    .addChoices(...Object.entries(CONFIG.VPS_PLANS).map(([key, plan]) => 
                        ({ name: `${key} - $${plan.price}/month`, value: key })
                    ))
                )
                .addStringOption(opt => opt.setName('os').setDescription('Operating system').setRequired(true)
                    .addChoices(
                        { name: '🐧 Ubuntu 22.04', value: 'ubuntu-22.04' },
                        { name: '🐧 Ubuntu 20.04', value: 'ubuntu-20.04' },
                        { name: '🎩 Debian 12', value: 'debian-12' },
                        { name: '🔴 CentOS 9', value: 'centos-9' }
                    ))
                .addStringOption(opt => opt.setName('name').setDescription('Custom name').setRequired(false)),
            execute: async (interaction) => await this.handleVPSCreate(interaction)
        });

        this.commands.set('vps-list', {
            data: new SlashCommandBuilder()
                .setName('vps-list')
                .setDescription('📋 List your VPS instances'),
            execute: async (interaction) => await this.handleVPSList(interaction)
        });

        this.commands.set('vps-info', {
            data: new SlashCommandBuilder()
                .setName('vps-info')
                .setDescription('📊 Get VPS information')
                .addStringOption(opt => opt.setName('vps_id').setDescription('VPS ID').setRequired(true)),
            execute: async (interaction) => await this.handleVPSInfo(interaction)
        });

        this.commands.set('vps-start', {
            data: new SlashCommandBuilder()
                .setName('vps-start')
                .setDescription('🚀 Start a VPS')
                .addStringOption(opt => opt.setName('vps_id').setDescription('VPS ID').setRequired(true)),
            execute: async (interaction) => await this.handleVPSStart(interaction)
        });

        this.commands.set('vps-stop', {
            data: new SlashCommandBuilder()
                .setName('vps-stop')
                .setDescription('🛑 Stop a VPS')
                .addStringOption(opt => opt.setName('vps_id').setDescription('VPS ID').setRequired(true)),
            execute: async (interaction) => await this.handleVPSStop(interaction)
        });

        this.commands.set('vps-delete', {
            data: new SlashCommandBuilder()
                .setName('vps-delete')
                .setDescription('🗑️ Delete a VPS')
                .addStringOption(opt => opt.setName('vps_id').setDescription('VPS ID').setRequired(true)),
            execute: async (interaction) => await this.handleVPSDelete(interaction)
        });

        // 💰 PAYMENT COMMANDS
        this.commands.set('deposit', {
            data: new SlashCommandBuilder()
                .setName('deposit')
                .setDescription('💳 Deposit funds')
                .addNumberOption(opt => opt.setName('amount').setDescription('Amount in USD').setRequired(true).setMinValue(1))
                .addStringOption(opt => opt.setName('method').setDescription('Payment method').setRequired(true)
                    .addChoices(
                        { name: '💎 Crypto', value: 'crypto' },
                        { name: '📱 UPI', value: 'upi' },
                        { name: '🏦 Manual', value: 'manual' }
                    )),
            execute: async (interaction) => await this.handleDeposit(interaction)
        });

        this.commands.set('balance', {
            data: new SlashCommandBuilder()
                .setName('balance')
                .setDescription('💰 Check balance'),
            execute: async (interaction) => await this.handleBalance(interaction)
        });

        // 🎮 GAME SERVER COMMANDS
        this.commands.set('gameserver-create', {
            data: new SlashCommandBuilder()
                .setName('gameserver-create')
                .setDescription('🎮 Create game server')
                .addStringOption(opt => opt.setName('game').setDescription('Game type').setRequired(true)
                    .addChoices(...Object.keys(CONFIG.GAME_CONFIGS).map(game => 
                        ({ name: game.split('_').map(w => w.charAt(0).toUpperCase() + w.slice(1)).join(' '), value: game })
                    ))
                .addStringOption(opt => opt.setName('plan').setDescription('Server plan').setRequired(true)
                    .addChoices(
                        { name: '🎮 Starter - $15/month', value: 'gaming_starter' },
                        { name: '⚡ Pro - $30/month', value: 'gaming_pro' },
                        { name: '🚀 Elite - $60/month', value: 'gaming_elite' }
                    )),
            execute: async (interaction) => await this.handleGameServerCreate(interaction)
        });

        // 🛠️ ADMIN COMMANDS
        this.commands.set('admin-node-add', {
            data: new SlashCommandBuilder()
                .setName('admin-node-add')
                .setDescription('🖥️ Add host node (Admin)')
                .setDefaultMemberPermissions(PermissionFlagsBits.Administrator)
                .addStringOption(opt => opt.setName('name').setDescription('Node name').setRequired(true))
                .addStringOption(opt => opt.setName('ip').setDescription('IP address').setRequired(true))
                .addStringOption(opt => opt.setName('username').setDescription('SSH username').setRequired(true))
                .addStringOption(opt => opt.setName('password').setDescription('SSH password').setRequired(true))
                .addStringOption(opt => opt.setName('type').setDescription('Node type').setRequired(true)
                    .addChoices(
                        { name: 'LXC', value: 'lxc' },
                        { name: 'Docker', value: 'docker' }
                    ))
                .addIntegerOption(opt => opt.setName('cpu').setDescription('CPU cores').setRequired(true))
                .addIntegerOption(opt => opt.setName('ram').setDescription('RAM in MB').setRequired(true))
                .addIntegerOption(opt => opt.setName('disk').setDescription('Disk in GB').setRequired(true)),
            execute: async (interaction) => await this.handleNodeAdd(interaction)
        });

        this.commands.set('admin-payment-verify', {
            data: new SlashCommandBuilder()
                .setName('admin-payment-verify')
                .setDescription('✅ Verify payment (Admin)')
                .setDefaultMemberPermissions(PermissionFlagsBits.Administrator)
                .addStringOption(opt => opt.setName('payment_id').setDescription('Payment ID').setRequired(true)),
            execute: async (interaction) => await this.handlePaymentVerify(interaction)
        });

        // 📊 UTILITY COMMANDS
        this.commands.set('status', {
            data: new SlashCommandBuilder()
                .setName('status')
                .setDescription('📊 System status'),
            execute: async (interaction) => await this.handleStatus(interaction)
        });

        this.commands.set('shop-plans', {
            data: new SlashCommandBuilder()
                .setName('shop-plans')
                .setDescription('🛍️ View available plans'),
            execute: async (interaction) => await this.handleShopPlans(interaction)
        });
    }

    setupEvents() {
        this.client.on('ready', () => {
            console.log(`🚀 Xeonix-Deployment Bot Online as ${this.client.user.tag}`);
            this.registerSlashCommands();
            this.startBackgroundTasks();
        });

        this.client.on('interactionCreate', async (interaction) => {
            if (interaction.isChatInputCommand()) {
                await this.handleSlashCommand(interaction);
            } else if (interaction.isButton()) {
                await this.handleButtonClick(interaction);
            }
        });
    }

    async handleSlashCommand(interaction) {
        const command = this.commands.get(interaction.commandName);
        if (!command) return;

        try {
            await command.execute(interaction);
        } catch (error) {
            console.error('Command Error:', error);
            await interaction.reply({ 
                content: '❌ Command failed: ' + error.message, 
                ephemeral: true 
            });
        }
    }

    async handleVPSCreate(interaction) {
        await interaction.deferReply();

        const planId = interaction.options.getString('plan');
        const os = interaction.options.getString('os');
        const name = interaction.options.getString('name');

        try {
            const result = await this.vpsManager.createVPS(
                interaction.user.id, planId, os, name
            );

            const embed = new EmbedBuilder()
                .setColor(0x00FF00)
                .setTitle('✅ VPS Created Successfully!')
                .setDescription(`**${name || 'VPS'}** is now ready!`)
                .addFields(
                    { name: '🆔 VPS ID', value: `\`${result.vpsId}\``, inline: true },
                    { name: '🌐 IP:Port', value: `\`${result.ip}:${result.port}\``, inline: true },
                    { name: '🔑 Password', value: `\`${result.password}\``, inline: true },
                    { name: '🔗 SSH Command', value: `\`${result.connection}\``, inline: false }
                )
                .setFooter({ text: 'Keep credentials secure!' });

            await interaction.editReply({ embeds: [embed] });

        } catch (error) {
            await interaction.editReply(`❌ VPS creation failed: ${error.message}`);
        }
    }

    async handleVPSList(interaction) {
        await interaction.deferReply();

        const vpsList = await this.vpsManager.db.getUserVPS(interaction.user.id);

        if (vpsList.length === 0) {
            return await interaction.editReply('📭 You have no VPS instances. Use `/vps-create` to get started!');
        }

        const embed = new EmbedBuilder()
            .setColor(0x0099FF)
            .setTitle('📋 Your VPS Instances')
            .setDescription(`Total: ${vpsList.length} VPS`);

        vpsList.forEach(vps => {
            const statusEmoji = vps.status === 'running' ? '🟢' : vps.status === 'stopped' ? '🔴' : '🟡';
            embed.addFields({
                name: `${statusEmoji} ${vps.name}`,
                value: `**ID:** \`${vps.id}\` | **Status:** ${vps.status}\n**IP:** ${vps.ip_address || 'N/A'}:${vps.ssh_port || 'N/A'} | **Resources:** ${vps.cpu}CPU/${vps.ram}MB/${vps.disk}GB`,
                inline: false
            });
        });

        await interaction.editReply({ embeds: [embed] });
    }

    async handleVPSInfo(interaction) {
        await interaction.deferReply();

        const vpsId = interaction.options.getString('vps_id');
        const vps = await this.vpsManager.db.getVPS(vpsId);
        const user = await this.vpsManager.db.getUser(interaction.user.id);

        if (!vps || vps.user_id !== user.id) {
            return await interaction.editReply('❌ VPS not found or access denied');
        }

        const stats = await this.vpsManager.getVPSStats(vpsId);

        const embed = new EmbedBuilder()
            .setColor(0x00FF00)
            .setTitle(`📊 VPS Info - ${vps.name}`)
            .addFields(
                { name: '🆔 VPS ID', value: `\`${vps.id}\``, inline: true },
                { name: '📛 Name', value: vps.name, inline: true },
                { name: '🔧 Status', value: vps.status, inline: true },
                { name: '💻 CPU', value: `${vps.cpu} cores`, inline: true },
                { name: '🧠 RAM', value: `${vps.ram} MB`, inline: true },
                { name: '💾 Disk', value: `${vps.disk} GB`, inline: true },
                { name: '🌐 IP', value: vps.ip_address || 'N/A', inline: true },
                { name: '🔌 Port', value: vps.ssh_port?.toString() || 'N/A', inline: true },
                { name: '📈 CPU Usage', value: `${stats.cpu}%`, inline: true }
            );

        const row = new ActionRowBuilder().addComponents(
            new ButtonBuilder().setCustomId(`start_${vpsId}`).setLabel('🚀 Start').setStyle(ButtonStyle.Success),
            new ButtonBuilder().setCustomId(`stop_${vpsId}`).setLabel('🛑 Stop').setStyle(ButtonStyle.Danger),
            new ButtonBuilder().setCustomId(`restart_${vpsId}`).setLabel('🔁 Restart').setStyle(ButtonStyle.Primary),
            new ButtonBuilder().setCustomId(`delete_${vpsId}`).setLabel('🗑️ Delete').setStyle(ButtonStyle.Secondary)
        );

        await interaction.editReply({ embeds: [embed], components: [row] });
    }

    async handleVPSStart(interaction) {
        await interaction.deferReply();
        const vpsId = interaction.options.getString('vps_id');
        
        try {
            await this.vpsManager.startVPS(vpsId);
            await interaction.editReply(`✅ VPS ${vpsId} started successfully!`);
        } catch (error) {
            await interaction.editReply(`❌ Failed to start VPS: ${error.message}`);
        }
    }

    async handleVPSStop(interaction) {
        await interaction.deferReply();
        const vpsId = interaction.options.getString('vps_id');
        
        try {
            await this.vpsManager.stopVPS(vpsId);
            await interaction.editReply(`✅ VPS ${vpsId} stopped successfully!`);
        } catch (error) {
            await interaction.editReply(`❌ Failed to stop VPS: ${error.message}`);
        }
    }

    async handleVPSDelete(interaction) {
        await interaction.deferReply();
        const vpsId = interaction.options.getString('vps_id');
        
        try {
            await this.vpsManager.deleteVPS(vpsId);
            await interaction.editReply(`✅ VPS ${vpsId} deleted successfully!`);
        } catch (error) {
            await interaction.editReply(`❌ Failed to delete VPS: ${error.message}`);
        }
    }

    async handleDeposit(interaction) {
        await interaction.deferReply({ ephemeral: true });

        const amount = interaction.options.getNumber('amount');
        const method = interaction.options.getString('method');

        try {
            const payment = await this.paymentManager.createPayment(interaction.user.id, amount, method);
            const paymentResponse = await this.paymentManager.getPaymentEmbed(payment, interaction);

            const row = new ActionRowBuilder().addComponents(
                new ButtonBuilder().setCustomId(`verify_${payment.id}`).setLabel('✅ Payment Verified').setStyle(ButtonStyle.Success),
                new ButtonBuilder().setCustomId(`cancel_${payment.id}`).setLabel('❌ Cancel').setStyle(ButtonStyle.Danger)
            );

            await interaction.editReply({ ...paymentResponse, components: [row] });

        } catch (error) {
            await interaction.editReply(`❌ Payment creation failed: ${error.message}`);
        }
    }

    async handleBalance(interaction) {
        await interaction.deferReply();

        const user = await this.db.getUser(interaction.user.id);
        const payments = await this.vpsManager.db.getDB().all(
            'SELECT * FROM payments WHERE user_id = ? ORDER BY created_at DESC LIMIT 5',
            [user.id]
        );

        const embed = new EmbedBuilder()
            .setColor(0x00FF00)
            .setTitle('💰 Account Balance')
            .setDescription(`**Current Balance:** $${user.balance.toFixed(2)}`)
            .addFields(
                { name: '👤 User', value: interaction.user.tag, inline: true },
                { name: '💎 Tier', value: user.tier, inline: true }
            );

        if (payments.length > 0) {
            const paymentText = payments.map(p => 
                `${p.status === 'verified' ? '✅' : p.status === 'pending' ? '🟡' : '❌'} $${p.amount} - ${p.method}`
            ).join('\n');
            embed.addFields({ name: '📋 Recent Payments', value: paymentText, inline: false });
        }

        await interaction.editReply({ embeds: [embed] });
    }

    async handleGameServerCreate(interaction) {
        await interaction.deferReply();

        const gameType = interaction.options.getString('game');
        const planId = interaction.options.getString('plan');

        try {
            const result = await this.vpsManager.createVPS(
                interaction.user.id, planId, gameType, null, gameType
            );

            const embed = new EmbedBuilder()
                .setColor(0x00FF00)
                .setTitle('🎮 Game Server Created!')
                .setDescription(`**${gameType}** server is now ready!`)
                .addFields(
                    { name: '🆔 Server ID', value: `\`${result.vpsId}\``, inline: true },
                    { name: '🌐 Connection', value: result.connection, inline: false },
                    { name: '🔑 Admin Pass', value: `\`${result.password}\``, inline: true }
                );

            await interaction.editReply({ embeds: [embed] });

        } catch (error) {
            await interaction.editReply(`❌ Game server creation failed: ${error.message}`);
        }
    }

    async handleNodeAdd(interaction) {
        await interaction.deferReply({ ephemeral: true });

        if (!interaction.memberPermissions.has(PermissionFlagsBits.Administrator)) {
            return await interaction.editReply('❌ Administrator permission required');
        }

        const nodeData = {
            id: uuidv4(),
            name: interaction.options.getString('name'),
            ip_address: interaction.options.getString('ip'),
            ssh_username: interaction.options.getString('username'),
            ssh_password: interaction.options.getString('password'),
            type: interaction.options.getString('type'),
            total_cpu: interaction.options.getInteger('cpu'),
            total_ram: interaction.options.getInteger('ram'),
            total_disk: interaction.options.getInteger('disk')
        };

        try {
            // Test connection
            const ssh = new NodeSSH();
            await ssh.connect({
                host: nodeData.ip_address,
                username: nodeData.ssh_username,
                password: nodeData.ssh_password
            });
            await ssh.dispose();

            await this.vpsManager.db.addHostNode(nodeData);

            const embed = new EmbedBuilder()
                .setColor(0x00FF00)
                .setTitle('✅ Host Node Added')
                .setDescription(`**${nodeData.name}** is now available for deployments`)
                .addFields(
                    { name: '🌐 IP', value: nodeData.ip_address, inline: true },
                    { name: '🔧 Type', value: nodeData.type.toUpperCase(), inline: true },
                    { name: '💻 Resources', value: `${nodeData.total_cpu}CPU/${nodeData.total_ram}MB/${nodeData.total_disk}GB`, inline: true }
                );

            await interaction.editReply({ embeds: [embed] });

        } catch (error) {
            await interaction.editReply(`❌ Failed to add node: ${error.message}`);
        }
    }

    async handlePaymentVerify(interaction) {
        await interaction.deferReply({ ephemeral: true });

        if (!interaction.memberPermissions.has(PermissionFlagsBits.Administrator)) {
            return await interaction.editReply('❌ Administrator permission required');
        }

        const paymentId = interaction.options.getString('payment_id');

        try {
            const result = await this.paymentManager.verifyPayment(paymentId, interaction.user.id);

            const embed = new EmbedBuilder()
                .setColor(0x00FF00)
                .setTitle('✅ Payment Verified')
                .setDescription(`**$${result.payment.amount}** added to user balance`)
                .addFields(
                    { name: '👤 User', value: result.user.username, inline: true },
                    { name: '💰 Amount', value: `$${result.payment.amount}`, inline: true },
                    { name: '🆔 Payment ID', value: paymentId, inline: true }
                );

            await interaction.editReply({ embeds: [embed] });

        } catch (error) {
            await interaction.editReply(`❌ Payment verification failed: ${error.message}`);
        }
    }

    async handleStatus(interaction) {
        await interaction.deferReply();

        const db = await this.db.getDB();
        const totalVPS = await db.get('SELECT COUNT(*) as count FROM vps_instances');
        const runningVPS = await db.get('SELECT COUNT(*) as count FROM vps_instances WHERE status = "running"');
        const totalUsers = await db.get('SELECT COUNT(*) as count FROM users');
        const onlineNodes = await db.get('SELECT COUNT(*) as count FROM host_nodes WHERE status = "online"');

        const embed = new EmbedBuilder()
            .setColor(0x00FF00)
            .setTitle('📊 System Status')
            .addFields(
                { name: '🤖 Bot Status', value: '🟢 Online', inline: true },
                { name: '👥 Total Users', value: totalUsers.count.toString(), inline: true },
                { name: '🖥️ Total VPS', value: totalVPS.count.toString(), inline: true },
                { name: '🚀 Running VPS', value: runningVPS.count.toString(), inline: true },
                { name: '🔌 Online Nodes', value: onlineNodes.count.toString(), inline: true },
                { name: '💾 Memory', value: `${(process.memoryUsage().rss / 1024 / 1024).toFixed(2)} MB`, inline: true }
            )
            .setFooter({ text: `Uptime: ${this.formatUptime(process.uptime())}` });

        await interaction.editReply({ embeds: [embed] });
    }

    async handleShopPlans(interaction) {
        await interaction.deferReply();

        const embed = new EmbedBuilder()
            .setColor(0x0099FF)
            .setTitle('🛍️ Available Plans')
            .setDescription('Choose from our VPS and Game Server plans');

        // VPS Plans
        Object.entries(CONFIG.VPS_PLANS).forEach(([id, plan]) => {
            if (!id.includes('gaming')) {
                embed.addFields({
                    name: `🏷️ ${id.toUpperCase()} - $${plan.price}/month`,
                    value: `💻 ${plan.cpu}CPU • 🧠 ${plan.ram}MB • 💾 ${plan.disk}GB • 📡 ${plan.bandwidth}GB\nUse: \`/vps-create plan:${id}\``,
                    inline: false
                });
            }
        });

        // Gaming Plans
        embed.addFields({ name: '🎮 Game Servers', value: 'Specialized gaming plans', inline: false });
        Object.entries(CONFIG.VPS_PLANS).forEach(([id, plan]) => {
            if (id.includes('gaming')) {
                embed.addFields({
                    name: `🎯 ${id.replace('gaming_', '').toUpperCase()} - $${plan.price}/month`,
                    value: `💻 ${plan.cpu}CPU • 🧠 ${plan.ram}MB • 👥 ${plan.slots} slots\nUse: \`/gameserver-create plan:${id}\``,
                    inline: true
                });
            }
        });

        await interaction.editReply({ embeds: [embed] });
    }

    async handleButtonClick(interaction) {
        if (interaction.customId.startsWith('verify_')) {
            if (!interaction.memberPermissions.has(PermissionFlagsBits.Administrator)) {
                return await interaction.reply({ content: '❌ Admin only', ephemeral: true });
            }

            const paymentId = interaction.customId.replace('verify_', '');
            await this.handlePaymentVerify(interaction, paymentId);

        } else if (interaction.customId.startsWith('start_')) {
            const vpsId = interaction.customId.replace('start_', '');
            await this.vpsManager.startVPS(vpsId);
            await interaction.reply({ content: `✅ VPS ${vpsId} started`, ephemeral: true });

        } else if (interaction.customId.startsWith('stop_')) {
            const vpsId = interaction.customId.replace('stop_', '');
            await this.vpsManager.stopVPS(vpsId);
            await interaction.reply({ content: `✅ VPS ${vpsId} stopped`, ephemeral: true });
        }
    }

    async registerSlashCommands() {
        try {
            const rest = new REST({ version: '10' }).setToken(process.env.DISCORD_TOKEN);
            const commands = Array.from(this.commands.values()).map(cmd => cmd.data.toJSON());
            
            await rest.put(
                Routes.applicationCommands(process.env.CLIENT_ID),
                { body: commands }
            );
            
            console.log(`✅ Registered ${commands.length} slash commands`);
        } catch (error) {
            console.error('Command registration failed:', error);
        }
    }

    startBackgroundTasks() {
        // Monitor VPS every minute
        cron.schedule('* * * * *', async () => {
            try {
                const db = await this.db.getDB();
                const vpsList = await db.all('SELECT * FROM vps_instances WHERE status = "running"');
                
                for (const vps of vpsList) {
                    try {
                        await this.vpsManager.getVPSStats(vps.id);
                    } catch (error) {
                        console.error(`Failed to monitor VPS ${vps.id}:`, error);
                    }
                }
            } catch (error) {
                console.error('Background monitoring failed:', error);
            }
        });

        // Update node status every 5 minutes
        cron.schedule('*/5 * * * *', async () => {
            try {
                const db = await this.db.getDB();
                const nodes = await db.all('SELECT * FROM host_nodes');
                
                for (const node of nodes) {
                    try {
                        const ssh = new NodeSSH();
                        await ssh.connect({
                            host: node.ip_address,
                            username: node.ssh_username,
                            password: node.ssh_password
                        });
                        await ssh.dispose();
                        await db.run('UPDATE host_nodes SET status = "online" WHERE id = ?', [node.id]);
                    } catch (error) {
                        await db.run('UPDATE host_nodes SET status = "offline" WHERE id = ?', [node.id]);
                    }
                }
            } catch (error) {
                console.error('Node status update failed:', error);
            }
        });

        console.log('🕒 Background tasks started');
    }

    formatUptime(seconds) {
        const days = Math.floor(seconds / (24 * 60 * 60));
        const hours = Math.floor((seconds % (24 * 60 * 60)) / (60 * 60));
        const minutes = Math.floor((seconds % (60 * 60)) / 60);
        return `${days}d ${hours}h ${minutes}m`;
    }

    async start() {
        await this.client.login(process.env.DISCORD_TOKEN);
    }
}

// 🚀 START THE MEGA BOT
const bot = new XeonixBot();
bot.start();

// Export for testing
module.exports = { XeonixBot, XeonixVPSManager, XeonixPaymentManager, XeonixDatabase };