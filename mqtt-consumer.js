require('./init')();

const mqtt = require('mqtt');
const { Pool } = require('pg');
const logger = require('./config/logger');
const dbConfig = require('./config/db');
const mqttConfig = require('./config/mqtt');

const TOPICS = [
    "LOCATION-DATA"
]

const BATCH_SIZE = 100;
const BATCH_TIMEOUT = 5000;
const MAX_RETRIES = 3;

class MQTTConsumer {
    constructor() {
        this.dbPool = new Pool(dbConfig);
        this.mqttClient = null;
        this.batchBuffer = [];
        this.batchTimer = null;
        this.deviceCache = new Map();
        this.isConnected = false;
        this.metrics = {
            totalMessages: 0,
            successfulInserts: 0,
            failedInserts: 0,
            batchCount: 0
        };

        this.preparedStatements = {
            insertDevice: `
                INSERT INTO devices (
                    device_id, device_name, manufacturer, model, imei, iccid,
                    firmware_version, device_type, work_model, last_latitude,
                    last_longitude, last_update
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                ON CONFLICT (device_id) DO UPDATE SET
                    last_latitude = EXCLUDED.last_latitude,
                    last_longitude = EXCLUDED.last_longitude,
                    last_update = EXCLUDED.last_update,
                    update_dt = CURRENT_TIMESTAMP
                RETURNING device_id
            `,
            insertSensorData: `
                INSERT INTO sensor_data (
                    device_id, terminal_num, hex_msg_id, msg_flow_id, location_type,
                    acc, latitude, longitude, altitude, speed, direction, gnss_time,
                    recv_time, mileage, gsm_value, gnss_value, voltage,
                    battery_percentage, battery_charge_status, status_operate,
                    status_confidential, status_load, status_oil_circuit,
                    status_oil_electric, status_door_lock, status_normal_data,
                    status_realtime_data, sensor_data_type, light_level,
                    temperature, humidity, accelerometer_x, accelerometer_y,
                    accelerometer_z, light_limit, temp_max, temp_min,
                    humidity_max, humidity_min, alarm_type_list, lbs_cells,
                    wifi_data, expand_map_raw, reply_msg, force_vector_x,
                    force_vector_y, force_vector_z, force_magnitude, force_threshold
                ) VALUES (
                    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
                    $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26,
                    $27, $28, $29, $30, $31, $32, $33, $34, $35, $36, $37, $38,
                    $39, $40, $41, $42, $43, $44, $45, $46, $47, $48, $49
                ) RETURNING id
            `,
            insertAlarm: `
                INSERT INTO device_alarms (
                    sensor_data_id, recv_time, device_id, alarm_type, details,
                    latitude, longitude, altitude
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            `
        };
    }

    async initialize() {
        try {
            await this.testDatabaseConnection();

            await this.connectMQTT();

            this.startBatchTimer();

            logger.info('MQTT Consumer initialized successfully');
        } catch (error) {
            logger.error('Failed to initialize MQTT Consumer:', error);
            throw error;
        }
    }

    async testDatabaseConnection() {
        try {
            const client = await this.dbPool.connect();
            const result = await client.query('SELECT NOW()');
            client.release();
            logger.info('Database connection successful:', result.rows[0]);
        } catch (error) {
            logger.error('Database connection failed:', error);
            throw error;
        }
    }

    async connectMQTT() {
        return new Promise((resolve, reject) => {
            this.mqttClient = mqtt.connect(mqttConfig.host);

            this.mqttClient.on('connect', () => {
                logger.info('Connected to MQTT broker');
                this.isConnected = true;

                TOPICS.forEach(topic => {
                    this.mqttClient.subscribe(topic, { qos: 1 }, (err) => {
                        if (err) {
                            logger.error(`Failed to subscribe to ${topic}:`, err);
                        } else {
                            logger.info(`Subscribed to topic: ${topic}`);
                        }
                    });
                });

                resolve();
            });

            this.mqttClient.on('message', (topic, message) => {
                this.handleMessage(topic, message);
            });

            this.mqttClient.on('error', (error) => {
                logger.error('MQTT connection error:', error);
                this.isConnected = false;
                reject(error);
            });

            this.mqttClient.on('reconnect', () => {
                logger.info('Reconnecting to MQTT broker...');
            });

            this.mqttClient.on('disconnect', () => {
                logger.warn('Disconnected from MQTT broker');
                this.isConnected = false;
            });
        });
    }

    handleMessage(topic, message) {
        try {
            this.metrics.totalMessages++;

            const data = JSON.parse(message.toString());

            this.batchBuffer.push({
                topic,
                data,
                timestamp: new Date()
            });

            logger.debug(`Message received on ${topic}. Buffer size: ${this.batchBuffer.length}`);

            if (this.batchBuffer.length >= BATCH_SIZE) {
                this.processBatch();
            }

        } catch (error) {
            logger.error('Error handling message:', error);
            this.metrics.failedInserts++;
        }
    }

    startBatchTimer() {
        this.batchTimer = setInterval(() => {
            if (this.batchBuffer.length > 0) {
                this.processBatch();
            }
        }, BATCH_TIMEOUT);
    }

    async processBatch() {
        if (this.batchBuffer.length === 0) return;

        const batch = [...this.batchBuffer];
        this.batchBuffer = [];
        this.metrics.batchCount++;

        logger.info(`Processing batch of ${batch.length} messages`);

        const client = await this.dbPool.connect();

        try {
            await client.query('BEGIN');

            for (const item of batch) {
                await this.processMessage(client, item.data, item.timestamp);
            }

            await client.query('COMMIT');
            this.metrics.successfulInserts += batch.length;

            logger.info(`Successfully processed batch of ${batch.length} messages`);

        } catch (error) {
            await client.query('ROLLBACK');
            logger.error('Batch processing failed:', error);
            this.metrics.failedInserts += batch.length;

            await this.retryFailedMessages(batch);
        } finally {
            client.release();
        }
    }

    async processMessage(client, data, timestamp) {
        try {
            await this.ensureDeviceExists(client, data);

            await this.insertSensorData(client, data, timestamp);

        } catch (error) {
            logger.error('Error processing individual message:', error);
            throw error;
        }
    }

    sanitizeString(str) {
        if (str == null || typeof str !== 'string') {
            return null; // Handle null or non-string inputs
        }
        return str.replace(/[\x00-\x1F\x7F-\x9F]/g, '').replace(/^"|"$/g, '').trim();
    }

    async ensureDeviceExists(client, data) {
        const deviceId = data.device_id || data.terminalNum;

        if (!deviceId) {
            throw new Error('No device identifier found in message');
        }

        if (this.deviceCache.has(deviceId)) {
            return;
        }

        let deviceInfo = {};
        if (data.expandMap && data.expandMap.device) {
            try {
                const cleanedDeviceString = typeof data.expandMap.device === 'string'
                    ? data.expandMap.device.replace(/[\x00-\x1F\x7F-\x9F]/g, '')
                    : JSON.stringify(data.expandMap.device);
                logger.debug('Raw device data:', data.expandMap.device);
                logger.debug('Cleaned device data:', cleanedDeviceString);
                const device = typeof data.expandMap.device === 'string'
                    ? JSON.parse(cleanedDeviceString)
                    : data.expandMap.device;
                deviceInfo = device;
            } catch (e) {
                logger.warn('Failed to parse device info:', e);
            }
        }

        const deviceParams = [
            this.sanitizeString(deviceId),
            this.sanitizeString(`GPS Tracker ${deviceId}`),
            this.sanitizeString('AOVX'),
            this.sanitizeString(deviceInfo.device_type || 'GPS_TRACKER'),
            this.sanitizeString(deviceInfo.imei || data.imei || null),
            this.sanitizeString(deviceInfo.iccid || data.iccid || null),
            this.sanitizeString(data.expandMap?.software_version || null),
            this.sanitizeString(deviceInfo.device_type || 'Unknown'),
            Number.isInteger(deviceInfo.work_model) ? deviceInfo.work_model : 1,
            Number.isFinite(data.lat || data.latitude) ? (data.lat || data.latitude) : null,
            Number.isFinite(data.lon || data.longitude) ? (data.lon || data.longitude) : null,
            new Date()
        ];

        logger.debug('Device params:', deviceParams);
        await client.query(this.preparedStatements.insertDevice, deviceParams);
        this.deviceCache.set(deviceId, true);
    }

    async insertSensorData(client, data, receivedTime) {
        const statusMap = data.statusMap || {};

        let sensorData = {};
        if (data.expandMap?.sensor) {
            try {
                const sensor = typeof data.expandMap.sensor === 'string'
                    ? JSON.parse(data.expandMap.sensor)
                    : data.expandMap.sensor;
                sensorData = Array.isArray(sensor) ? sensor[0] : sensor;
            } catch (e) {
                logger.warn('Failed to parse sensor data:', e);
            }
        }

        let accelX = 0, accelY = 0, accelZ = 0;
        if (sensorData.accelerometer) {
            const accelMatch = sensorData.accelerometer.match(/x:(-?\d+),y:(-?\d+),z:(-?\d+)/);
            if (accelMatch) {
                accelX = parseInt(accelMatch[1]);
                accelY = parseInt(accelMatch[2]);
                accelZ = parseInt(accelMatch[3]);
            }
        }

        // Extract force vector and related fields, with fallbacks
        const forceVector = data.force_vector || (data.force_alarm?.force_vector_tuple) || {};
        const forceX = Number.isFinite(forceVector.Fx) ? forceVector.Fx : null;
        const forceY = Number.isFinite(forceVector.Fy) ? forceVector.Fy : null;
        const forceZ = Number.isFinite(forceVector.Fz) ? forceVector.Fz : null;
        const forceMagnitude = Number.isFinite(data.force_magnitude) ? data.force_magnitude : (data.force_alarm?.force_magnitude || null);
        const forceThreshold = data.force_alarm?.force_threshold ? parseFloat(data.force_alarm.force_threshold) : null;

        const sensorParams = [
            data.device_id || data.terminalNum,
            data.terminalNum,
            data.hexMsgId,
            data.msgFlowId,
            data.locationType,
            data.acc,
            data.lat,
            data.lon,
            data.altitude,
            data.speed,
            data.direction,
            data.gnssTime ? new Date(data.gnssTime) : null,
            receivedTime,
            data.mileage,
            data.gsmValue,
            data.gnssValue,
            data.voltage,
            data.battery,
            data.expandMap?.battery_charge,
            statusMap.operate || 0,
            statusMap.confidential || 0,
            statusMap.load || 0,
            statusMap.oil_circuit || 0,
            statusMap.oil_electric || 0,
            statusMap.door_lock || 0,
            statusMap.normal_data || 0,
            statusMap.realtime_data || 0,
            sensorData.data_type || 0,
            sensorData.light,
            parseFloat(sensorData.temperature) || null,
            parseFloat(sensorData.humidity) || null,
            accelX,
            accelY,
            accelZ,
            sensorData.light_limit,
            parseFloat(sensorData.temp_max) || null,
            parseFloat(sensorData.temp_min) || null,
            sensorData.hum_max,
            sensorData.hum_min,
            JSON.stringify(data.alarmTypeList || []),
            JSON.stringify(data.lbsCells || []),
            data.expandMap?.wifi ? JSON.stringify(data.expandMap.wifi) : null,
            JSON.stringify(data.expandMap || {}),
            data.replyMsg,
            forceX,
            forceY,
            forceZ,
            forceMagnitude,
            forceThreshold
        ];


        const result = await client.query(this.preparedStatements.insertSensorData, sensorParams);
        const sensorDataId = result.rows[0].id; 

        const expandMap = data.expandMap || {};
        for (const key in expandMap) {
            if (key.endsWith('_alarm_describe')) {
                const alarmType = key.replace('_alarm_describe', '');
                let details;
                try {
                    details = JSON.parse(expandMap[key]);
                } catch (e) {
                    logger.warn(`Failed to parse alarm details for ${key}:`, e);
                    continue;
                }

                const alarmParams = [
                    sensorDataId,
                    receivedTime,
                    data.device_id || data.terminalNum,
                    alarmType,
                    details,
                    data.lat,
                    data.lon,
                    data.altitude
                ];

                await client.query(this.preparedStatements.insertAlarm, alarmParams);
            }
        }
        if (sensorData.data_type === 2) {
            const motionAlarmDetails = {
                accelerometer: {
                    x: accelX,
                    y: accelY,
                    z: accelZ
                },
                data_type: sensorData.data_type,
                timestamp: receivedTime,
                temperature: parseFloat(sensorData.temperature) || null,
                humidity: parseFloat(sensorData.humidity) || null,
                light: sensorData.light || null
            };

            const motionAlarmParams = [
                sensorDataId,
                receivedTime,
                data.device_id || data.terminalNum,
                'motion',
                motionAlarmDetails,
                data.lat,
                data.lon,
                data.altitude
            ];

            await client.query(this.preparedStatements.insertAlarm, motionAlarmParams);

            logger.info(`Motion alarm detected for device ${data.device_id || data.terminalNum} - X:${accelX}, Y:${accelY}, Z:${accelZ}`);
        }

        // Handle force alarm
        if (data.force_alarm) {
            const forceAlarmDetails = {
                force_magnitude: forceMagnitude,
                force_threshold: forceThreshold,
                force_vector: { Fx: forceX, Fy: forceY, Fz: forceZ },
                timestamp: receivedTime
            };

            const forceAlarmParams = [
                sensorDataId,
                receivedTime,
                data.device_id || data.terminalNum,
                'force',
                forceAlarmDetails,
                data.lat,
                data.lon,
                data.altitude
            ];

            await client.query(this.preparedStatements.insertAlarm, forceAlarmParams);

            logger.info(`Force alarm detected for device ${data.device_id || data.terminalNum} - Magnitude: ${forceAlarmDetails.force_magnitude}, Threshold: ${forceAlarmDetails.force_threshold}`);
        }
    }

    async retryFailedMessages(batch) {
        logger.info(`Retrying ${batch.length} failed messages individually`);

        for (const item of batch) {
            for (let retry = 0; retry < MAX_RETRIES; retry++) {
                const client = await this.dbPool.connect();
                try {
                    await client.query('BEGIN');
                    await this.processMessage(client, item.data, item.timestamp);
                    await client.query('COMMIT');
                    this.metrics.successfulInserts++;
                    break;
                } catch (error) {
                    await client.query('ROLLBACK');
                    if (retry === MAX_RETRIES - 1) {
                        logger.error(`Failed to process message after ${MAX_RETRIES} retries:`, error);
                        this.metrics.failedInserts++;
                    }
                } finally {
                    client.release();
                }
            }
        }
    }

    getMetrics() {
        return {
            ...this.metrics,
            isConnected: this.isConnected,
            bufferSize: this.batchBuffer.length,
            cacheSize: this.deviceCache.size
        };
    }

    async shutdown() {
        logger.info('Shutting down MQTT Consumer...');

        if (this.batchBuffer.length > 0) {
            await this.processBatch();
        }

        if (this.batchTimer) {
            clearInterval(this.batchTimer);
        }

        if (this.mqttClient) {
            this.mqttClient.end();
        }

        await this.dbPool.end();

        logger.info('MQTT Consumer shut down successfully');
    }
}

const consumer = new MQTTConsumer();

process.on('SIGINT', async () => {
    logger.info('Received SIGINT, shutting down gracefully...');
    await consumer.shutdown();
    process.exit(0);
});

process.on('SIGTERM', async () => {
    logger.info('Received SIGTERM, shutting down gracefully...');
    await consumer.shutdown();
    process.exit(0);
});

consumer.initialize()
    .then(() => {
        logger.info('MQTT Consumer started successfully');

        setInterval(() => {
            const metrics = consumer.getMetrics();
            logger.info('Metrics:', metrics);
        }, 30000);
    })
    .catch((error) => {
        logger.error('Failed to start MQTT Consumer:', error);
        process.exit(1);
    });

module.exports = MQTTConsumer;