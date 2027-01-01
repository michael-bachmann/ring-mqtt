import RingSocketDevice from './base-socket-device.js'
import PanelState, { panelReports, validTime } from './security-panel-state.js'
import { allAlarmStates } from '../lib/ring-client/index.js'
import utils from '../lib/utils.js'
import state from '../lib/state.js'

export default class SecurityPanel extends RingSocketDevice {
    constructor(deviceInfo) {
        super(deviceInfo, 'alarm', 'alarmState')
        this.deviceData.mdl = 'Alarm Control Panel'
        this.deviceData.name = `${this.device.location.name} Alarm`

        this.bypassCapableDevices = deviceInfo.bypassCapableDevices

        this.panel = new PanelState(this.device.data)
        this.attributeEvents = new Map()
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
                targetState: this.ringModeToMqttState(this.panel.data.mode),
                unconfirmedFields: [],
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
        this.scheduleExitDelay()
    }

    subscribeToDeviceUpdates() {
        const handleDocuments = message => {
            for (const report of panelReports(message, this.deviceId)) {
                this.handlePanelUpdate(report, message.context)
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

    handlePanelUpdate(report, context) {
        const update = this.panel.apply(report)
        const attributes = this.data.attributes
        const unconfirmed = [...this.panel.unconfirmed].sort()
        let changed = unconfirmed.join() !== attributes.unconfirmedFields.join()
        attributes.unconfirmedFields = unconfirmed

        if (update.mode) {
            const target = this.ringModeToMqttState(update.mode)
            changed ||= attributes.targetState !== target
            attributes.targetState = target
        }
        if (update.mode || 'transitionDelayEndTimestamp' in update) { this.scheduleExitDelay() }
        if (!this.isOnline()) { return }

        // State publication must not depend on the REST lookup for the user's name.
        for (const type of report.impulses) {
            let prefix
            if (type === 'security-panel.alarm-cleared' && !this.panel.unconfirmed.has('alarmInfo') &&
                (update.alarmInfo === null || update.alarmInfo?.state === 'all-clear')) {
                prefix = 'alarmCleared'
            } else if (update.mode && (type === 'security-panel.mode-switched.' + update.mode ||
                type === 'security-panel.exit-delay')) {
                prefix = update.mode === 'none' ? 'lastDisarmed' : 'lastArmed'
            }
            if (prefix) {
                const key = prefix === 'alarmCleared' ? 'alarmInfo' : 'mode'
                this.updateAlarmAttributes({ context }, prefix, this.panel.times.get(key)?.time)
                changed = true
            }
        }
        this.publishState(update, changed)
    }

    scheduleExitDelay() {
        clearTimeout(this.exitTimer)
        const { mode, transitionDelayEndTimestamp } = this.panel.data
        const remaining = transitionDelayEndTimestamp - Date.now()
        if (mode === 'none' || !validTime(transitionDelayEndTimestamp) || remaining <= 0) { return }
        this.exitTimer = setTimeout(() => {
            this.scheduleExitDelay()
            this.finishExitDelay()
        }, Math.min(remaining, 2147483647))
        this.exitTimer.unref?.()
    }

    finishExitDelay() {
        if (this.isOnline() && this.data.publishedState === 'arming' && this.ringModeToMqttState() !== 'arming') {
            this.publishAlarmState()
        }
    }

    publishAttributes() {
        return super.publishAttributes(this.panel.data)
    }

    // Convert Ring alarm modes to Home Assistant alarm control panel MQTT state
    ringModeToMqttState(mode) {
        // If using actual device mode, return arming/pending/triggered states
        if (!mode) {
            if (allAlarmStates.includes(this.panel.data.alarmInfo?.state)) {
                return this.panel.data.alarmInfo.state === 'entry-delay' ? 'pending' : 'triggered'
            }
            if (['some', 'all'].includes(this.panel.data.mode) && this.panel.data.transitionDelayEndTimestamp > Date.now()) {
                return 'arming'
            }
        }

        switch (mode ?? this.panel.data.mode) {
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

    async updateAlarmAttributes(message, attrPrefix, fallbackTime) {
        const context = message.context ?? {}
        const timestamp = validTime(context.eventOccurredTsMs) ? context.eventOccurredTsMs : (fallbackTime ?? Date.now())
        const attributes = this.data.attributes
        const event = { timestamp }
        if (this.attributeEvents.get(attrPrefix)?.timestamp >= timestamp) { return }
        this.attributeEvents.set(attrPrefix, event)
        const initiatingUser = context.initiatingEntityName || context.initiatingEntityType
        attributes[`${attrPrefix}By`] = initiatingUser || null
        attributes[`${attrPrefix}Time`] = new Date(timestamp).toISOString()

        if (context.initiatingEntityType !== 'user' || !context.initiatingEntityId) { return }
        try {
            const user = await this.getUserInfo(context.initiatingEntityId)
            if (!user || this.attributeEvents.get(attrPrefix) !== event) { return }
            attributes[`${attrPrefix}By`] = `${user.firstName} ${user.lastName}`
            if (this.isOnline()) {
                this.finishExitDelay()
                this.publishAlarmAttributes()
            }
        } catch (err) {
            this.debug(err.message)
            this.debug('Could not get user information from Ring API')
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

    publishState(update, attributesChanged = false) {
        const alarmState = this.ringModeToMqttState()
        if (!update || (alarmState !== 'unknown' && alarmState !== this.data.publishedState)) {
            this.publishAlarmState()
        } else {
            if (attributesChanged) { this.publishAlarmAttributes() }
            if ('alarmInfo' in update) { this.publishAttributes() }
        }

        const sirenState = (this.panel.data.siren?.state === 'on') ? 'ON' : 'OFF'
        this.mqttPublish(this.entity.siren.state_topic, sirenState)

        if (this.entity.police && this.entity.fire) {
            const alarms = [...this.panel.alarms]
            const policeState = alarms.some(state => /burglar|panic/.test(state)) ? 'ON' : 'OFF'
            if (policeState === 'ON') {
                this.debug('Burglar alarm is triggered for ' + this.device.location.name)
            }
            this.mqttPublish(this.entity.police.state_topic, policeState)

            const fireState = alarms.some(state => /co|fire/.test(state)) ? 'ON' : 'OFF'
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
        } else if (setAlarmSuccess === 'unconfirmed') {
            this.debug('Could not confirm the requested mode. Stopping retries.')
        } else if (setAlarmSuccess == 'unknown') {
            this.debug('Unknown alarm arming mode requested.')
        }
    }

    async trySetAlarmMode(message, bypassDeviceIds) {
        let alarmTargetMode, command
        this.debug(`Set alarm mode: ${message}`)
        switch(message.toLowerCase()) {
            case 'disarm':
                command = this.device.location.disarm()
                alarmTargetMode = 'none'
                break
            case 'arm_home':
                command = this.device.location.armHome(bypassDeviceIds)
                alarmTargetMode = 'some'
                break
            case 'arm_away':
                command = this.device.location.armAway(bypassDeviceIds)
                alarmTargetMode = 'all'
                break
            default:
                this.debug('Cannot set alarm mode: Unknown')
                return 'unknown'
        }

        // The SDK resolves on its first matching update. If that disagrees
        // with accepted panel data, avoid both a false success and a retry.
        let acknowledged = false
        command.then(() => { acknowledged = true }, err => { this.debug(err) })
        await utils.sleep(1)
        const matches = this.panel.data.mode === alarmTargetMode
        if (this.panel.unconfirmed.has('mode') || acknowledged !== matches) { return 'unconfirmed' }
        if (matches) {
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
