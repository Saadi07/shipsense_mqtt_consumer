const mqttConfig = {
    host: process.env.MQTT_HOST || 'localhost',
    port: process.env.MQTT_PORT || 1883,
   // username: process.env.MQTT_USERNAME,
   // password: process.env.MQTT_PASSWORD,
   // clientId: process.env.MQTT_CLIENT_ID || `mqtt_consumer_${Date.now()}`,
    keepalive: 60,
    reconnectPeriod: 1000,
    connectTimeout: 30000,
    clean: true,
    rejectUnauthorized: false
};
module.exports =  mqttConfig;
