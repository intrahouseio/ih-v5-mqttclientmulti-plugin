/*
 * MQTT client Multi V5
 */

const util = require('util');
const app = require('./app');

(async () => {
  let plugin;
  try {
    const opt = getOptFromArgs();
    const pluginapi = opt && opt.pluginapi ? opt.pluginapi : 'ih-plugin-api';
    plugin = require(pluginapi + '/index.js')();
    plugin.log('MQTT client Multi has started.', 0);

    // Получить все данные по devhard (nodes, channels)
    plugin.channels.data = await plugin.channels.get()
    plugin.log('Received channels: ' + util.inspect(plugin.channels.data), 1);

    // Получить параметры экземпляра
    plugin.params.data = await plugin.params.get();
    plugin.params.loglevel = plugin.params.data.loglevel;
    plugin.logger.setParams(plugin.params.data)
    plugin.log('Received params: ' + util.inspect(plugin.params.data));

    app(plugin);
  } catch (err) {
    const txt = 'Ошибка при инициализации: ' + util.inspect(err);
    //process.send({ type: 'debug', txt });
    process.exit(255);
  }
})();

function getOptFromArgs() {
  let opt;
  try {
    opt = JSON.parse(process.argv[2]);
  } catch (e) {
    opt = {};
  }
  return opt;
}