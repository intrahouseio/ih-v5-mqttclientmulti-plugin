/**
 * lib/mqtt-node-client.js - Individual MQTT node client class.
 */

const util = require('util');
const mqtt = require('mqtt');
const Converter = require('./converter');
const Scanner = require('./scanner');
const { processTimestamp } = require('./utils');

class MQTTNodeClient {
  constructor(plugin, node, channels, channelToNode, nodeSysConnIds, node_id) {
    this.plugin = plugin;
    this.node = node;
    this.channels = channels;
    this.channelToNode = channelToNode;
    this.node_id = node_id;
    this.sysConnId = nodeSysConnIds[node_id] || null;
    this.client = null;
    this.converter = new Converter();
    this.scanner = null;
    this.state = { connected: false, oldTopics: [] };
    this.buffer = { data: [], timer: null };
    this.FLUSH_INTERVAL = 500; // ms
    this.retryTimer = null;  // Для manual retry
    this.retryDelay = 5000;  // Базовый delay для retry (можно сделать exponential)

    // Инициализация
    this.converter.createSubMap(this.channels);
    this.topics = this.converter.getSubMapTopics();

    this.plugin.log(`Initialized MQTTNodeClient for ${this.node.chan}: ${this.channels.length} channels, topics: ${util.inspect(this.topics)}`, 1);
    if (!this.topics || this.topics.length === 0) {
      this.plugin.log(`WARNING: No topics to subscribe for ${this.node.chan} — check channels r=1 and topic fields!`, 2);
    }
  }

  // connect() — базовый, без retry
  connect() {
    if (this.client && this.client.connected) {
      this.plugin.log(`Already connected to ${this.node.chan}`, 1);
      return;
    }

    // Опции подключения
    const options = {
      host: this.node.host,
      port: this.node.port,
      protocol: this.node.protocol || 'mqtt',
      // resubscribe: false,  // По умолчанию false — manual only
      connectTimeout: 10000,  // 10s на connect
      keepalive: 20,
      reconnectPeriod: 5000,
      //protocolVersion: 3.1
    };

    // Will
    if (this.node.willtopic) {
      options.will = {
        topic: this.node.willtopic,
        payload: this.node.willpayload,
        qos: this.node.willqos || 0,
        retain: !!this.node.willretain
      };
    }

    // Clean session
    if (this.node.clean == 0) {
      options.clean = 0;
      options.clientId = this.node.clientId;
    }

    // Auth
    if (this.node.use_password) {
      options.username = this.node.username;
      options.password = this.node.password;
    }

    // TLS
    if (this.node.protocol === 'mqtts' && this.node.useselfsigned) {
      const fs = require('fs');
      options.key = fs.readFileSync(this.node.key);
      options.cert = fs.readFileSync(this.node.cert);
      options.ca = fs.readFileSync(this.node.ca);
      options.rejectUnauthorized = false;
    }

    this.client = mqtt.connect(options);
    this.attachEvents();

    this.plugin.log(`Connecting to ${this.node.chan} (${this.node.host}:${this.node.port})...`, 1);
  }

  // retryConnect(delay = 5000) — manual retry с delay
  retryConnect(delay = 5000) {
    if (this.retryTimer) clearTimeout(this.retryTimer);
    this.retryTimer = setTimeout(() => {
      this.plugin.log(`Retry connect for ${this.node.chan} after ${delay}ms...`, 1);
      this.connect();
    }, delay);
  }

  // startWithRetry(initialDelay = 0) — для initial вызова с retry
  startWithRetry(initialDelay = 0) {
    if (initialDelay > 0) {
      this.retryConnect(initialDelay);
    } else {
      this.connect();
    }
  }

  // attachEvents() — с force subscribe в connect, retry в errors
  attachEvents() {
    Date.now() + '_' + Math.random().toString(36).substr(2, 5);
    //this.plugin.log(`Attaching events for ${this.node.chan}`, 1);

    // Connect — force manual resubscribe
    this.client.on('connect', (packet) => {
      const connectTime = Date.now();
      if (this.sysConnId) {
        this.plugin.sendData([{ id: this.sysConnId, value: 1, chstatus: 0, ts: connectTime }]);
      }
      this.plugin.log(`Connect success at ${connectTime} for ${this.node.chan} (sessionPresent: ${packet.sessionPresent})`, 1);
      if (!this.state.connected) {
        const chData = this.channels.map(item => ({ id: item._id, chstatus: 0, quality: 0, ts: connectTime }));
        this.plugin.sendData(chData);
        /*if (this.sysConnId) {
          this.plugin.sendData([{ id: this.sysConnId, value: 1, chstatus: 0, ts: connectTime }]);
        }*/
        this.state.connected = true;
      }

      // LWT
      if (this.node.willtopic) {
        this.publish(this.node.willtopic, this.node.recoverypayload || 'connected', {
          retain: this.node.willretain || false,
          qos: Number(this.node.willqos) || 0
        });
      }

      // Session
      if (packet.sessionPresent) {
        this.plugin.log(`Session restored for ${this.node.chan}, queued messages incoming`, 1);
      } else {
        this.plugin.log(`New session for ${this.node.chan}, no queued messages`, 1);
      }

      // Force manual resubscribe (поскольку resubscribe=false)
      setTimeout(() => {
        const subTime = Date.now();
        if (this.topics && this.topics.length > 0) {
          this.plugin.log(` Manual resubscribe at ${subTime} (delay: ${subTime - connectTime}ms) for ${this.node.chan}: ${util.inspect(this.topics)}`, 1);
          this.subscribe(this.topics);
        } else {
          this.plugin.log(`Skipping resubscribe for ${this.node.chan} — no topics`, 1);
        }
      }, 500);
    });

    // Suback для проверки
    /*this.client.on('suback', (packet) => {
      const subAckTime = Date.now();
      this.plugin.log(` SUBACK at ${subAckTime} for ${this.node.chan}: granted QoS [${packet.granted.join(', ')}]`, 1);
    });*/

    // Message
    this.client.on('message', (topic, message) => {
      const msgTime = Date.now();
      if (!this.state.connected) {
          this.plugin.sendData([{ id: this.sysConnId, value: 1, chstatus: 0}]);
        this.plugin.log(` Message while disconnected? Forcing at ${msgTime}.`, 1);
        this.state.connected = true;
      }
      this.plugin.log(`Message From ${this.node.chan} topic: ${topic}: ${message.toString('utf8')}`, 1);
      let msgStr = message.toString().trim();

      // Обработка сканера
      if (this.scanner && this.scanner.status > 0) {
        //this.plugin.log("Scanner message " +util.inspect(msgStr))
        this.scanner.process(topic, msgStr);
      }
      if (msgStr.includes('\\')) {
        msgStr = msgStr.replace(/\\/g, '\\\\');
      }
      let data = this.converter.convertIncoming(topic, msgStr, this.node.chan);
      //this.plugin.log(` Converted data: ${util.inspect(data)}`, 1);
      if (!data) {
        //this.plugin.log(` No data from converter — dropping`, 1);
        return;
      }

      // Archive/array
      let arch = false;
      if (!this.plugin.params.data.arrayAsData) {
        try {
          const parsed = JSON.parse(msgStr);
          if (Array.isArray(parsed)) {
            arch = true;
            data = this.converter.convertIncomingArchive(topic, msgStr);
          }
        } catch (e) { }
      }

      // ts extract
      if (this.plugin.params.data.extract_ts && this.plugin.params.data.ts_field && data[0]) {
        processTimestamp(data, this.plugin.params.data.ts_field);
      }

      this.plugin.sendData(data);
      //this.bufferData(data);
    });

    // Errors — hard close + retry
    ['error', 'offline', 'disconnect'].forEach(event => {
      this.client.on(event, (err) => {
        if (!this.state.connected) {
          // уже обрабатывали отключение → игнорируем повторные события
          this.plugin.log(`Ignoring ${event} while already disconnected`, 2);
          return;
        }
        const errTime = Date.now();
        this.plugin.log(` ${event} at ${errTime} for ${this.node.chan}: ${util.inspect(err || '')}`, 1);
        if (err && err.code === 'ECONNREFUSED') {
          this.plugin.log(` Refused at ${errTime} — starting retry cycle`, 1);
        }
        if (this.state.connected) {
          const statusTime = Date.now();
          const chData = this.channels.map(item => ({ id: item._id, chstatus: 1, ts: statusTime }));
          this.plugin.sendData(chData);
          if (this.sysConnId) {
            this.plugin.sendData([{ id: this.sysConnId, value: 0, chstatus: 0, ts: statusTime }]);
          }
          this.state.connected = false;
        }
        // Hard close и retry — "начинать с начала"
        this.disconnect();
        this.retryConnect(this.retryDelay);
      });
    });

    // End — лог
    this.client.on('end', () => {
      this.plugin.log(` End at ${Date.now()} for ${this.node.chan} — retrying soon`, 1);
    });
  }

  // Partial rebuild: unsubscribe old + subscribe new
  partialRebuild(newTopics) {
    if (!this.client || !this.client.connected) return;

    const oldTopics = this.state.oldTopics || [];
    if (oldTopics.length > 0) {
      this.client.unsubscribe(oldTopics);
      this.plugin.log(`Unsubscribed old topics for ${this.node.chan}: ${util.inspect(oldTopics)}`, 1);
    }
    if (newTopics && newTopics.length > 0) {
      this.subscribe(newTopics);
      this.plugin.log(`Resubscribed new topics for ${this.node.chan}: ${util.inspect(newTopics)}`, 1);
    }
    this.state.oldTopics = newTopics;
    this.topics = newTopics;
  }

  // Disconnect
  disconnect() {
    if (this.retryTimer) {
      clearTimeout(this.retryTimer);
      this.retryTimer = null;
    }
    if (this.client) {
      this.client.end(true);  // Force end
      this.client = null;
    }
    this.flushBuffer();
    this.plugin.log(`Disconnected for ${this.node.chan} — ready for retry`, 1);
  }

  // Subscribe
  subscribe(topics) {
    if (!Array.isArray(topics)) topics = [topics];
    if (this.client) {
      this.client.subscribe(topics, err => {
        if (err) {
          this.plugin.log('Subscribe error: ' + util.inspect(err), 1);
        } else {
          this.plugin.log(`Subscribed to ${topics.length} topics: ${String(topics)}`, 1);
        }
      });
    }

  }

  // Publish
  publish(topic, message, options = {}) {
    if (this.client && this.state.connected) {
      this.client.publish(topic, message, options, err => {
        if (err) this.plugin.log('Publish error: ' + err, 1);
      });
    }

  }

  // Buffer data
  bufferData(data) {
    if (!this.buffer.timer) {
      this.buffer.timer = setTimeout(() => this.flushBuffer(), this.FLUSH_INTERVAL);
    }
    this.buffer.data.push(data);
  }

  // Flush buffer
  flushBuffer() {
    if (this.buffer.data.length > 0) {
      const allData = this.buffer.data.flat();
      this.plugin.sendData(allData);
      this.buffer.data = [];
      this.buffer.timer = null;
    }
  }

  // Start scan
  startScan(scanObj) {
    if (!this.client || !this.state.connected) {
      this.plugin.log(`Scan error: not connected for node ${this.node_id}`, 1);
      return;
    }
    this.scanner = new Scanner(this.plugin, this.node.chan, `${this.node.host}:${this.node.port}`);

    const res = this.scanner.request(scanObj);
    if (res) {
      this.subscribe(['#']);
    }
  }

  // Stop scan
  stopScan() {
    if (this.scanner) {
      this.scanner.stop();
      this.scanner = null;
    }
    if (this.client) {
      this.client.unsubscribe('#');
      if (this.topics) {
        this.subscribe(this.topics);
      }
    }
  }

  // Update channels and rebuild
  updateChannels(newChannels, newSysConnId) {
    this.channels = newChannels;
    this.sysConnId = newSysConnId;
    this.converter = new Converter();
    this.converter.createSubMap(this.channels);
    const newTopics = this.converter.getSubMapTopics();
    if (this.state.connected) {
      this.partialRebuild(newTopics);
    } else {
      this.topics = newTopics;
    }
  }
}

module.exports = MQTTNodeClient;