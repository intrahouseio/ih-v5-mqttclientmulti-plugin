class Converter {
  constructor() {
    this.subMap = new Map();
  }

  createSubMap(channels) {
    if (!Array.isArray(channels)) return;
    channels.forEach(item => {
      if (item._id && item.topic) {
        const topic = item.topic;
        if (!this.subMap.has(topic)) this.subMap.set(topic, []);
        if (!this.subMap.get(topic).includes(item._id)) {
          this.subMap.get(topic).push(item._id);
        }
      }
    });
  }

  getSubMapTopics() {
    return this.subMap.size > 0 ? [...this.subMap.keys()] : null;
  }

  convertIncoming(topic, message, node) {
    let data = [];
    if (this.subMap.has(topic)) {
      data = this.subMap.get(topic).map(id => ({ id: id, topic, node, value: message, chstatus: 0, ts: Date.now() }));
    }
    return data.length > 0 ? data : null;
  }

  convertIncomingArchive(topic, message) {
    if (!this.subMap.has(topic)) return null;
    const messageArr = JSON.parse(message);
    let res = [];
    this.subMap.get(topic).forEach(id => {
      messageArr.forEach(item => res.push({ id: id, value: item.value, ts: item.ts }));
    });
    return res.sort((a, b) => a.ts - b.ts);
  }
}

module.exports = Converter;