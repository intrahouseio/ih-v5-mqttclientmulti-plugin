/**
 * app.js - MQTT client Multi (без extra channels)
 * Main entry point: Initializes nodes from shared channel data, handles events, and manages clients.
 */

const MQTTNodeClient = require('./lib/client');
const { processTimestamp, formMessage, removeBorderQuotes } = require('./lib/utils');
const util = require('util');

module.exports = async function (plugin) {
  let nodeClients = {}; // parentId (node._id) -> MQTTNodeClient
  let channelToNode = {}; // channel._id -> parentId (node._id)
  let channels = []; // global read channels (r=1, with shared node info)
  let current_scanning_node = null;

  // Функция загрузки только channels (с shared node info)
  async function loadChannels() {
    try {
      channels = await plugin.channels.get(); // Только r=1 каналы с inherited fields от nodes
      plugin.log(`Loaded ${channels.length} read channels with node info`, 1);
    } catch (err) {
      plugin.log(`Error loading channels: ${util.inspect(err)}`, 2);
      channels = [];
    }
  }

  // Функция группировки: channelToNode и sysConnIds по parent (node._id)
  function groupChannelsByNodes() {
    channelToNode = {};
    const nodeSysConnIds = {}; // parentId -> sys_conn channel._id

    // Простой маппинг: channel -> parent (node._id)
    channels.forEach(ch => {
      if (ch.parent) { // Только если есть parent (узел)
        channelToNode[ch._id] = ch.parent;
      } else {
        // Если нет parent — skip или fallback (например, null; здесь skip для publish/scan)
        plugin.log(`Channel ${ch._id} without parent — skipping for grouping`, 1);
      }
    });

    // Unique parents (node ids) и sys_conn для каждой группы
    const uniqueParents = [...new Set(Object.values(channelToNode))].filter(Boolean);
    uniqueParents.forEach(parentId => {
      const nodeChannels = channels.filter(ch => channelToNode[ch._id] === parentId);
      const sysConnChannel = nodeChannels.find(ch => ch.chan === 'sys_conn');
      nodeSysConnIds[parentId] = sysConnChannel ? sysConnChannel._id : null;
      plugin.log(`Group for node ${parentId}: ${nodeChannels.length} channels, sys_conn: ${nodeSysConnIds[parentId] || 'none'}`, 1);
    });

    plugin.log(`Grouped: ${Object.keys(channelToNode).length} channels by ${uniqueParents.length} nodes`, 1);
    return nodeSysConnIds;
  }

  // Initial load
  await loadChannels();
  //const nodeSysConnIds = groupChannelsByNodes();

  // Функция создания виртуального node из shared fields (из первого канала группы)
  function createVirtualNode(parentId, nodeChannels) {
    if (nodeChannels.length === 0) return null;
    const firstCh = nodeChannels[0]; // Shared fields одинаковые для группы
    return {
      _id: parentId,
      chan: firstCh.parentname || `Node_${parentId}`, // Или desc от node, если shared
      host: firstCh.host,
      port: firstCh.port,
      protocol: firstCh.protocol || 'mqtt',
      use_password: firstCh.use_password,
      username: firstCh.username,
      password: firstCh.password, // Уже расшифровано? Нет, plugin.getPassword() в client!
      willtopic: firstCh.willtopic,
      willpayload: firstCh.willpayload,
      willqos: firstCh.willqos,
      willretain: firstCh.willretain,
      recoverypayload: firstCh.recoverypayload,
      clean: firstCh.clean,
      clientId: firstCh.clientId,
      useselfsigned: firstCh.useselfsigned,
      key: firstCh.key, // Если shared, но файлы — лучше в node; adjust если нужно
      cert: firstCh.cert,
      ca: firstCh.ca,
      r: 1 // Active
    };
  }

  async function rebuild() {
    try {
      plugin.log('Rebuilding clients and subscriptions...', 1);

      // Regroup перед rebuild (на случай изменений)
      const currentNodeSysConnIds = groupChannelsByNodes();

      // Cleanup old clients
      const currentParentIds = [...new Set(Object.values(channelToNode))].filter(Boolean);
      const currentParentSet = new Set(currentParentIds);
      Object.keys(nodeClients).forEach(id => {
        //if (!currentParentSet.has(id)) {
          nodeClients[id].disconnect();
          delete nodeClients[id];
       // }
      });

      // Для каждой unique группы (по parentId): строим virtualNode и client
      currentParentIds.forEach(parentId => {
        const nodeChannels = channels.filter(ch => channelToNode[ch._id] === parentId);
        if (nodeChannels.length === 0) return; // Skip empty

        const virtualNode = createVirtualNode(parentId, nodeChannels);
        if (!virtualNode?.host || !virtualNode?.port) {
          plugin.log(`Skip invalid node group ${parentId}: missing host/port`, 1);
          return;
        }

        const node_id = parentId;
        const sysConnId = currentNodeSysConnIds[node_id];

        let client = nodeClients[node_id];
        if (client) {
          // Обновляем: новые каналы и sysConnId
          client.updateChannels(nodeChannels, sysConnId);
          plugin.log(`Updated client for node ${virtualNode.chan} (${parentId}) with ${nodeChannels.length} channels`, 1);
        } else {
          // Создаём новый
          client = new MQTTNodeClient(plugin, virtualNode, nodeChannels, channelToNode, currentNodeSysConnIds, node_id);
          nodeClients[node_id] = client;
          plugin.log(`Created client for node ${virtualNode.chan} (${parentId}) with ${nodeChannels.length} channels`, 1);
        }

        if (!client.state.connected) {
          client.startWithRetry();  // Initial connect с retry
        }
      });

      plugin.log('Rebuild completed successfully.', 1);
    } catch (err) {
      plugin.log(`Rebuild error: ${util.inspect(err)}`, 2);
    }
  }

  // Initial build
  await rebuild();

  // onAct: write (commands на каналы — publish via parent/node)
  plugin.onAct(message => {
    plugin.log('Commands: ' + util.inspect(message.data), 1);
    message.data.forEach(item => {
      const node_id = channelToNode[item.id]; // parentId
      if (!node_id || !nodeClients[node_id] || !nodeClients[node_id].state.connected || !item.pubtopic) {
        plugin.log(`Publish skipped for ${item.id}: no connection to broker`, 1);
        return;
      }
      const client = nodeClients[node_id];
      let topic = item.pubtopic;
      let message = item.value;
      if (!item.chanId && item.pubmessage) {
        // Старый вариант - до версии сервера 5.5.140
        message = formMessage(item.pubmessage, item.value);
      } else {
        message = removeBorderQuotes(String(message));
      }
      const options = { retain: !!item.retain, qos: Number(item.qos) || 0 };
      //plugin.log("options " + util.inspect(options))
      client.publish(topic, message, options);
    });
  });

  // onChange: channels changed — reload и regroup/rebuild
  plugin.onChange('channels', async () => {
    plugin.log('Channels changed, reloading and rebuilding...', 1);
    try {
      await loadChannels(); // Reload channels (с updated shared info)
      groupChannelsByNodes(); // Regroup

      // Flush buffers
      //Object.values(nodeClients).forEach(client => client.flushBuffer());

      await rebuild(); // Rebuild с новыми группами
    } catch (err) {
      plugin.log(`onChange error: ${util.inspect(err)}`, 2);
    }
  });

  // onScan: сканирование (по subnode = parentId?)
  plugin.onScan(scanObj => {
    plugin.log('scanObj ' + util.inspect(scanObj), 1);
    if (!scanObj) return;
    let node_id = scanObj.subnode; // Предполагаем subnode = parentId (node._id)
    if (scanObj.stop == 1) {
      node_id = current_scanning_node;
      if (!node_id) {
        plugin.log('Scan stop: no current scanning node', 1);
        return;
      }
    } else {
      current_scanning_node = node_id;
    }
    const client = nodeClients[node_id];
    if (!client) {
      plugin.log(`Scan error: client not found for node ${node_id}`, 1);
      return;
    }
    if (scanObj.stop == 1) {
      client.stopScan();
      current_scanning_node = null;
    } else {
      client.startScan(scanObj);
    }
  });

  // Shutdown
  process.on('SIGTERM', () => {
    Object.values(nodeClients).forEach(client => client.disconnect());
    plugin.exit(0);
  });
};