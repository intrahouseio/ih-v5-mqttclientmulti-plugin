/**
 * lib/utils.js - Utility functions for MQTT handling.
 */

/**
 * Processes timestamp extraction from data items.
 * @param {Array} data - Array of data items.
 * @param {string} ts_field - Field name for timestamp.
 */
function processTimestamp(data, ts_field) {
  data.forEach(item => {
    if (item.chan === 'sys_conn') return;
    try {
      let obj = JSON.parse(item.value);
      if (obj[ts_field]) {
        if (typeof obj[ts_field] === 'string') {
          item.ts = new Date(obj[ts_field] + 'Z').getTime();
        } else if (typeof obj[ts_field] === 'number') {
          item.ts = obj[ts_field];
        }
      }
    } catch (e) {
      // Лог в plugin, но поскольку utils global, передать plugin?
      // В оригинале plugin.log, но здесь utils. Можно оставить как есть, или инжектить.
      console.log(`Parse error for item ${item.id}: ${e.message}`); // Fallback
    }
  });
}

/**
 * Forms a message using a template or value.
 * @param {string} mes - Message template.
 * @param {*} value - Value to insert.
 * @returns {string} Formatted message.
 */
function formMessage(mes, value) {
  if (mes.includes('value')) {
    const func = new Function('value', `return String(${mes});`);
    return func(value) || '';
  }
  return removeBorderQuotes(mes || value);
}

/**
 * Removes bordering quotes from a string.
 * @param {string} str - Input string.
 * @returns {string} String without bordering quotes.
 */
function removeBorderQuotes(str) {
  if (typeof str !== 'string') return str;
  return (str.startsWith('"') || str.startsWith("'")) ? str.slice(1, -1) : str;
}

module.exports = {
  processTimestamp,
  formMessage,
  removeBorderQuotes
};