import RingSocketDevice from './base-socket-device.js'
import { allAlarmStates } from '../lib/ring-client/index.js'
import utils from '../lib/utils.js'
import state from '../lib/state.js'

export default class SecurityPanel extends RingSocketDevice {
    constructor(deviceInfo) {
        super(deviceInfo, 'alarm', 'alarmState')
        this.deviceData.mdl = 'Alarm Control Panel'
        this.deviceData.name = `${this.device.location.name} Alarm`

        this.bypassCapableDevices = deviceInfo.bypassCapableDevices

        this.panelData = this.device.data
        this.data = {
            publishedState: this.ringModeToMqttState(),
            attributes: {
                alarmClearedBy: null,
                alarmClearedTime: null,
                entrySecondsLeft: 0,
                exitSecondsLeft: 0,
                lastArmedBy: null,
                lastArmedTime: null,
                lastDisarmedBy: null,
                lastDisarmedTime: null,
                targetState: this.ringModeToMqttState(this.panelData.mode),
            }
        }

        this.entity = {
            ...this.entity,
            alarm: {
                component: 'alarm_control_panel',
                attributes: true,
                isMainEntity: true
            },
            siren: {
                component: 'switch',
                icon: 'mdi:alarm-light',
                name: `Siren`
            },
            ...utils.config().enable_panic ? {
                police: {
                    component: 'switch',
                    name: `Panic - Police`,
                    icon: 'mdi:police-badge'
                },
                fire: {
                    component: 'switch',
                    name: `Panic - Fire`,
                    icon: 'mdi:fire'
                }
            } : {}
        }

        this.initAlarmAttributes()
    }

    subscribeToDeviceUpdates() {
        const handleDocuments = message => {
            // Multiple partial documents in one batch can share a timestamp.
            const beforeBatch = this.panelData.lastUpdate
            for (const item of message.body ?? []) {
                const zid = item.device?.v1?.zid ?? item.general?.v2?.zid
                if (zid === this.deviceId) {
                    this.handlePanelUpdate(item, message, beforeBatch)
                }
            }
        }
        this.device.location.onDeviceList.subscribe(handleDocuments)
        this.device.location.onDataUpdate.subscribe(message => {
            if (message.datatype === 'DeviceInfoDocType') {
                handleDocuments(message)
            } else if (this.isOnline() && message.datatype === 'PassthruType') {
                const countdown = message.body?.find(item =>
                    item.zid === this.deviceId && item.type === 'security-panel.countdown')
                if (countdown) { this.processCountdown(countdown.data) }
            }
        })
    }

    // Reconnects and batched updates can carry the mode without a mode-switch event.
    handlePanelUpdate(panel, message, beforeBatch) {
        // RingDevice merges even older documents before notifying subscribers.
        // Keep accepted panel data separate so a later full publish cannot regress.
        const update = { ...panel.general?.v2, ...panel.device?.v1 }
        if (!['none', 'some', 'all'].includes(update.mode)) { delete update.mode }
        const isList = message.msg === 'DeviceInfoDocGetList'
        const impulse = !isList && panel.impulse?.v1?.find(i =>
            /^security-panel\.(mode-switched\.(some|all|none)|exit-delay|alarm-cleared)$/.test(i.impulseType))
        const timestamp = update.lastUpdate ?? (isList ? undefined : message.context?.eventOccurredTsMs)
        if (timestamp != null && (!Number.isFinite(timestamp) || timestamp < this.panelData.lastUpdate)) { return }
        // A list without a newer timestamp cannot supersede a dated panel update.
        if (beforeBatch != null && (timestamp == null || timestamp === beforeBatch)) {
            if (isList || (!impulse && update.mode && update.mode !== this.panelData.mode)) { return }
        }

        if (timestamp != null) {
            update.lastUpdate = timestamp
        } else {
            delete update.lastUpdate
        }
        this.panelData = { ...this.panelData, ...update }
        if (update.mode) {
            this.data.attributes.targetState = this.ringModeToMqttState(update.mode)
        }
        if (!this.isOnline()) { return }
        if (impulse) { this.processAlarmMode(message, impulse.impulseType) }
        this.publishState(update, impulse)
    }

    publishAttributes() {
        return super.publishAttributes(this.panelData)
    }

    // Convert Ring alarm modes to Home Assistant alarm control panel MQTT state
    ringModeToMqttState(mode) {
        // If using actual device mode, return arming/pending/triggered states
        if (!mode) {
            if (['some', 'all'].includes(this.panelData.mode) && this.panelData.transitionDelayEndTimestamp > Date.now()) {
                return 'arming'
            } else if (allAlarmStates.includes(this.panelData.alarmInfo?.state)) {
                return this.panelData.alarmInfo.state === 'entry-delay' ? 'pending' : 'triggered'
            }
        }

        switch (mode ?? this.panelData.mode) {
            case 'none':
                return 'disarmed'
            case 'some':
                return 'armed_home'
            case 'all':
                return 'armed_away'
            default:
                return 'unknown'
        }
    }

    async initAlarmAttributes() {
        const alarmEvents = await this.device.location.getHistory({ affectedId: this.deviceId })
        const armEvents = alarmEvents.filter(e =>
            Array.isArray(e.body?.[0]?.impulse?.v1) &&
            e.body[0].impulse.v1.filter(i =>
                i.impulseType.match(/security-panel\.mode-switched\.(?:some|all)/)
            ).length > 0
        )
        if (armEvents.length > 0) {
            this.updateAlarmAttributes(armEvents[0], 'lastArmed')
        }

        const disarmEvents = alarmEvents.filter(e =>
            Array.isArray(e.body?.[0]?.impulse?.v1) &&
            e.body[0].impulse.v1.filter(i =>
                i.impulseType.match(/security-panel\.mode-switched\.none/)
            ).length > 0
        )
        if (disarmEvents.length > 0) {
            this.updateAlarmAttributes(disarmEvents[0], 'lastDisarmed')
        }
    }

    async updateAlarmAttributes(message, attrPrefix) {
        const context = message.context ?? {}
        const timestamp = context.eventOccurredTsMs ?? Date.now()
        let initiatingUser = context.initiatingEntityName || context.initiatingEntityType

        if (context.initiatingEntityType === 'user' && context.initiatingEntityId) {
            try {
                const userInfo = await this.getUserInfo(context.initiatingEntityId)
                if (userInfo) {
                    initiatingUser = `${userInfo.firstName} ${userInfo.lastName}`
                } else {
                    throw new Error('Invalid user information was returned by API')
                }
            } catch (err) {
                this.debug(err.message)
                this.debug('Could not get user information from Ring API')
            }
        }

        // A later event can complete its user lookup first.
        if (timestamp < Date.parse(this.data.attributes[`${attrPrefix}Time`])) { return }
        this.data.attributes[`${attrPrefix}By`] = initiatingUser || null
        this.data.attributes[`${attrPrefix}Time`] = new Date(timestamp).toISOString()
    }

    async processAlarmMode(message, impulseType) {
        const alarmState = this.ringModeToMqttState()
        switch (impulseType.split('.').pop()) {
            case 'alarm-cleared':
                await this.updateAlarmAttributes(message, 'alarmCleared')
                break
            case 'none':
                await this.updateAlarmAttributes(message, 'lastDisarmed')
                break
            default:
                await this.updateAlarmAttributes(message, 'lastArmed')
        }

        if (!this.isOnline() || alarmState !== this.ringModeToMqttState()) { return }
        if (alarmState === this.data.publishedState) {
            this.publishAlarmAttributes()
        } else {
            this.publishAlarmState()
        }
    }

    processCountdown(countdown) {
        if (countdown) {
            if (countdown.transition === 'exit') {
                this.data.attributes.entrySecondsLeft = 0
                this.data.attributes.exitSecondsLeft = countdown.timeLeft
            } else {
                this.data.attributes.entrySecondsLeft = countdown.timeLeft
                this.data.attributes.exitSecondsLeft = 0
            }

            // Suppress attribute publish if countdown event comes before mode switch
            if (this.data.publishedState !== this.data.attributes.targetState) {
                this.publishAlarmAttributes()
            }
        }
    }

    publishState(update, impulse) {
        const alarmState = this.ringModeToMqttState()
        const stateChanged = alarmState !== 'unknown' && alarmState !== this.data.publishedState
        const hasAlarmData = update && (update.mode || 'alarmInfo' in update || 'transitionDelayEndTimestamp' in update)
        if (!update || ['pending', 'triggered'].includes(alarmState) || (!impulse && hasAlarmData && stateChanged)) {
            this.publishAlarmState()
        }

        const sirenState = (this.panelData.siren?.state === 'on') ? 'ON' : 'OFF'
        this.mqttPublish(this.entity.siren.state_topic, sirenState)

        if (utils.config().enable_panic) {
            const policeState = this.panelData.alarmInfo?.state?.match(/burglar|panic/) ? 'ON' : 'OFF'
            if (policeState === 'ON') {
                this.debug('Burglar alarm is triggered for ' + this.device.location.name)
            }
            this.mqttPublish(this.entity.police.state_topic, policeState)

            const fireState = this.panelData.alarmInfo?.state?.match(/co|fire/) ? 'ON' : 'OFF'
            if (fireState === 'ON') {
                this.debug('Fire alarm is triggered for ' + this.device.location.name)
            }
            this.mqttPublish(this.entity.fire.state_topic, fireState)
        }
    }

    publishAlarmState() {
        this.data.publishedState = this.ringModeToMqttState()
        this.mqttPublish(this.entity.alarm.state_topic, this.data.publishedState)
        this.publishAlarmAttributes()
        this.publishAttributes()
    }

    publishAlarmAttributes() {
        // If published state is not a state with a countdown timer, zero out entry/exit times
        if (!this.data.publishedState.match(/arming|pending/)) {
            this.data.attributes.entrySecondsLeft = 0
            this.data.attributes.exitSecondsLeft = 0
        }
        this.mqttPublish(this.entity.alarm.json_attributes_topic, JSON.stringify(this.data.attributes), 'attr')
    }

    // Process messages from MQTT command topic
    processCommand(command, message) {
        const entityKey = command.split('/')[0]
        switch (command) {
            case 'alarm/command':
                this.setAlarmMode(message)
                break;
            case 'siren/command':
                this.setSirenMode(message)
                break;
            case 'police/command':
                if (this.entity.hasOwnProperty(entityKey)) {
                    this.setPoliceMode(message)
                }
                break;
            case 'fire/command':
                if (this.entity.hasOwnProperty(entityKey)) {
                    this.setFireMode(message)
                }
                break;
            default:
                this.debug(`Received message to unknown command topic: ${command}`)
        }
    }

    // Set Alarm Mode on received MQTT command message
    async setAlarmMode(message) {
        this.debug(`Received set alarm mode ${message} for location ${this.device.location.name} (${this.locationId})`)

        // Try to set alarm mode and retry after delay if mode set fails
        // Performing initial arming attempt with no delay
        let retries = 5
        let setAlarmSuccess = false
        while (retries-- > 0 && !(setAlarmSuccess)) {
            let bypassDevices = new Array()

            if (message.toLowerCase() !== 'disarm') {
                // During arming, check for sensors that require bypass
                // Get all devices that allow bypass
                const savedStates = state.getAllSavedStates()

                bypassDevices = this.bypassCapableDevices
                    .filter((device) => {
                        return savedStates[device.id]?.bypass_mode === 'Always' ||
                        (savedStates[device.id]?.bypass_mode === 'Faulted' && device.data.faulted)
                    }).map((d) => {
                        return { name: `${d.name} [${savedStates[d.id].bypass_mode}]`, id: d.id }
                    })

                if (bypassDevices.length > 0) {
                    this.debug(`The following sensors will be bypassed [Reason]: ${bypassDevices.map(d => d.name).join(', ')}`)
                } else {
                    this.debug('No sensors will be bypased')
                }
            }

            setAlarmSuccess = await this.trySetAlarmMode(message, bypassDevices.map(d => d.id))

            // On failure delay 10 seconds for next set attempt
            if (!setAlarmSuccess) { await utils.sleep(10) }
        }

        // Check the return status and print some debugging for failed states
        if (!setAlarmSuccess) {
            this.debug('Alarm could not enter proper arming mode after all retries...Giving up!')
        } else if (setAlarmSuccess == 'unknown') {
            this.debug('Unknown alarm arming mode requested.')
        }
    }

    async trySetAlarmMode(message, bypassDeviceIds) {
        let alarmTargetMode
        this.debug(`Set alarm mode: ${message}`)
        switch(message.toLowerCase()) {
            case 'disarm':
                this.device.location.disarm().catch(err => { this.debug(err) })
                alarmTargetMode = 'none'
                break
            case 'arm_home':
                this.device.location.armHome(bypassDeviceIds).catch(err => { this.debug(err) })
                alarmTargetMode = 'some'
                break
            case 'arm_away':
                this.device.location.armAway(bypassDeviceIds).catch(err => { this.debug(err) })
                alarmTargetMode = 'all'
                break
            default:
                this.debug('Cannot set alarm mode: Unknown')
                return 'unknown'
        }

        // Sleep a few seconds and check if alarm entered requested mode
        await utils.sleep(1);
        if (this.device.data.mode == alarmTargetMode) {
            this.debug(`Alarm for location ${this.device.location.name} successfully entered ${message} mode`)
            return true
        } else {
            this.debug(`Alarm for location ${this.device.location.name} failed to enter requested arm/disarm mode!`)
            return false
        }
    }

    async setSirenMode(message) {
        switch(message.toLowerCase()) {
            case 'on':
                this.debug(`Activating siren for ${this.device.location.name}`)
                this.device.location.soundSiren().catch(err => { this.debug(err) })
                break;
            case 'off': {
                this.debug(`Deactivating siren for ${this.device.location.name}`)
                this.device.location.silenceSiren().catch(err => { this.debug(err) })
                break;
            }
            default:
                this.debug('Received invalid command for siren!')
        }
    }

    async setPoliceMode(message) {
        switch(message.toLowerCase()) {
            case 'on':
                this.debug(`Activating burglar alarm for ${this.device.location.name}`)
                this.device.location.triggerBurglarAlarm().catch(err => { this.debug(err) })
                break;
            case 'off': {
                this.debug(`Deactivating burglar alarm for ${this.device.location.name}`)
                this.device.location.setAlarmMode('none').catch(err => { this.debug(err) })
                break;
            }
            default:
                this.debug('Received invalid command for panic!')
        }
    }

    async setFireMode(message) {
        switch(message.toLowerCase()) {
            case 'on':
                this.debug(`Activating fire alarm for ${this.device.location.name}`)
                this.device.location.triggerFireAlarm().catch(err => { this.debug(err) })
                break;
            case 'off': {
                this.debug(`Deactivating fire alarm for ${this.device.location.name}`)
                this.device.location.setAlarmMode('none').catch(err => { this.debug(err) })
                break;
            }
            default:
                this.debug('Received invalid command for panic!')
        }
    }
}
