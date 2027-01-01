import RingDevice from './base-ring-device.js'
import utils from '../lib/utils.js'

// Base class for devices that communicate with hubs via websocket (alarm/smart lighting)
export default class RingSocketDevice extends RingDevice {
    constructor(deviceInfo, category, primaryAttribute) {
        super(deviceInfo, category, primaryAttribute, 'socket')

        // Set default device data for Home Assistant device registry
        this.deviceData = {
            ids: [ this.deviceId ],
            name: this.device.name,
            mf: (this.device.data && this.device.data.manufacturerName) ? this.device.data.manufacturerName : 'Ring',
            mdl: this.device.deviceType
        }

        this.subscribeToDeviceUpdates()
    }

    subscribeToDeviceUpdates() {
        this.device.onData.subscribe((data) => {
            if (this.isOnline()) { this.publishState(data) }
        })
    }

    // Publish device discovery, set online, and send all state data
    async publish(locationConnected) {
        if (locationConnected) {
            await this.publishDiscovery()
            // Sleep for a few seconds to give HA time to process discovery message
            await utils.sleep(2)
            await this.online()
            this.publishState()
        }
    }

    // Create device discovery data
    initAttributeEntities(primaryAttribute) {
        this.entity = {
            ...this.entity,
            info: {
                component: 'sensor',
                category: 'diagnostic',
                ...primaryAttribute
                    ? { value_template: `{{ value_json["${primaryAttribute}"] | default("") }}` }
                    : { value_template: '{{ value_json["commStatus"] | default("") }}' }
            },
            ...this.device.data.hasOwnProperty('batteryLevel') ? {
                battery: {
                    component: 'sensor',
                    category: 'diagnostic',
                    device_class: 'battery',
                    unit_of_measurement: '%',
                    state_class: 'measurement',
                    parent_state_topic: 'info/state',
                    attributes: 'battery',
                    value_template: '{{ value_json["batteryLevel"] | default("") }}'
                }
            } : {},
            ...this.device.data.hasOwnProperty('tamperStatus') ? {
                tamper: {
                    component: 'binary_sensor',
                    category: 'diagnostic',
                    device_class: 'tamper',
                    parent_state_topic: 'info/state',
                    value_template: '{% if value_json["tamperStatus"] is equalto "tamper" %}ON{% else %}OFF{% endif %}'
                }
            } : {},
            ... this.device.data.hasOwnProperty('networkConnection') && this.device.data.networkConnection === 'wlan0'
                && this.device.data.hasOwnProperty('networks') && this.device.data.networks.hasOwnProperty('wlan0') ? {
                    wireless: {
                        component: 'sensor',
                        category: 'diagnostic',
                        device_class: 'signal_strength',
                        unit_of_measurement: 'dBm',
                        parent_state_topic: 'info/state',
                        attributes: 'wireless',
                        value_template: '{{ value_json["wirelessSignal"] | default("") }}'
                    }
                } : {}
        }
    }

    // Publish device info
    async publishAttributes(data = this.device.data) {
        // Get full set of device data and publish to info topic JSON attributes
        const attributes = {
            ... data.hasOwnProperty('acStatus') ? { acStatus: data.acStatus } : {},
            ... data.hasOwnProperty('alarmInfo') && data.alarmInfo !== null && data.alarmInfo.hasOwnProperty('state')
                ? { alarmState: data.alarmInfo.state }
                : (this.device.deviceType === 'security-panel')
                    ? { alarmState: 'all-clear' } : {},
            ... data.hasOwnProperty('batteryLevel')
                ? { batteryLevel: data.batteryLevel === 99 ? 100 : data.batteryLevel } : {},
            ... data.hasOwnProperty('batteryStatus') && data.batteryStatus !== 'none'
                ? { batteryStatus: data.batteryStatus } : {},
            ... (data.hasOwnProperty('auxBattery') && data.auxBattery.hasOwnProperty('level'))
                ? { auxBatteryLevel: data.auxBattery.level === 99 ? 100 : data.auxBattery.level } : {},
            ... (data.hasOwnProperty('auxBattery') && data.auxBattery.hasOwnProperty('status'))
                ? { auxBatteryStatus: data.auxBattery.status } : {},
            ... data.hasOwnProperty('brightness')
                ? { brightness: data.brightness } : {},
            ... data.hasOwnProperty('chirps') && this.device.deviceType == 'security-keypad'
                ? { chirps: data.chirps } : {},
            ... data.hasOwnProperty('commStatus')
                ? { commStatus: data.commStatus } : {},
            ... data.hasOwnProperty('firmwareUpdate')
                ? { firmwareStatus: data.firmwareUpdate.state } : {},
            ... data.hasOwnProperty('lastCommTime')
                ? { lastCommTime: utils.getISOTime(data.lastCommTime) } : {},
            ... data.hasOwnProperty('lastUpdate')
                ? { lastUpdate: utils.getISOTime(data.lastUpdate) } : {},
            ... data.hasOwnProperty('linkQuality')
                ? { linkQuality: data.linkQuality } : {},
            ... data.hasOwnProperty('powerSave')
                ? { powerSave: data.powerSave } : {},
            ... data.hasOwnProperty('serialNumber')
                ? { serialNumber: data.serialNumber } : {},
            ... data.hasOwnProperty('tamperStatus')
                ? { tamperStatus: data.tamperStatus } : {},
            ... data.hasOwnProperty('volume')
                ? {volume: data.volume } : {},
            ... data.hasOwnProperty('maxVolume')
                ? {maxVolume: data.maxVolume } : {},
            ... data.hasOwnProperty('networkConnection') && data.networkConnection === 'wlan0'
                && data.hasOwnProperty('networks') && data.networks.hasOwnProperty('wlan0')
                    ? { wirelessNetwork: data.networks.wlan0.ssid, wirelessSignal: data.networks.wlan0.rssi } : {}
        }
        this.mqttPublish(this.entity.info.state_topic, JSON.stringify(attributes), 'attr')
        this.publishAttributeEntities(attributes)
    }
}
