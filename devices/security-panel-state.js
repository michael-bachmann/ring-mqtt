import { allAlarmStates } from '../lib/ring-client/index.js'

const alarmFields = ['mode', 'alarmInfo', 'siren', 'transitionDelayEndTimestamp']

export function validTime(value) {
    return Number.isSafeInteger(value) && value >= 0 && value <= 8640000000000000
}

function validField(key, value) {
    switch (key) {
        case 'mode': return ['none', 'some', 'all'].includes(value)
        case 'alarmInfo': return value === null || value?.state === 'all-clear' || allAlarmStates.includes(value?.state)
        case 'siren': return ['on', 'off'].includes(value?.state)
        case 'transitionDelayEndTimestamp': return value === null || validTime(value)
        default: return value !== undefined
    }
}

function stateOf(value) {
    return value?.state ?? value
}

// An ambiguous clear must never mask an alarm or turn off an active siren.
function priority(value) {
    if (value?.state === 'entry-delay') { return 1 }
    return value?.state === 'on' || allAlarmStates.includes(value?.state) ? 2 : 0
}

// Ring may split one report into multiple documents. Keep distinct times separate
// and collect all fragments for a given instant before any MQTT publication.
export function panelReports(message, deviceId) {
    const isList = message.msg === 'DeviceInfoDocGetList'
    const event = message.context?.eventOccurredTsMs
    const eventTime = !isList && validTime(event) ? event : undefined
    const fragments = []
    const documentTimes = new Set()
    for (const item of message.body ?? []) {
        if ((item.device?.v1?.zid ?? item.general?.v2?.zid) !== deviceId) { continue }
        const fields = { ...item.general?.v2, ...item.device?.v1 }
        if (fields.lastUpdate != null) {
            if (!validTime(fields.lastUpdate)) { continue }
            documentTimes.add(fields.lastUpdate)
        }
        fragments.push({ fields, impulses: item.impulse?.v1 })
    }
    // Group an undated companion with the sole dated report for publication.
    // A group is not a clock. Only fields from a dated fragment get its time.
    const [onlyTime] = documentTimes.size === 1 ? documentTimes : []
    const reports = new Map()
    for (const { fields, impulses } of fragments) {
        const timestamp = fields.lastUpdate ?? onlyTime ?? eventTime
        if (!reports.has(timestamp)) {
            reports.set(timestamp, {
                timestamp, eventTime, isList, fields: {}, dated: new Set(),
                alarms: new Set(), conflicts: new Set(), impulses: []
            })
        }
        const report = reports.get(timestamp)
        for (const [key, value] of Object.entries(fields)) {
            if (key === 'lastUpdate' || !validField(key, value)) { continue }
            if (fields.lastUpdate != null) { report.dated.add(key) }
            if (key === 'alarmInfo' && priority(value)) { report.alarms.add(value.state) }
            const previous = report.fields[key]
            if (alarmFields.includes(key) && previous !== undefined && stateOf(previous) !== stateOf(value)) {
                report.conflicts.add(key)
                if (priority(previous) >= priority(value)) { continue }
            }
            report.fields[key] = value
        }
        if (!isList) {
            for (const impulse of impulses ?? []) {
                report.impulses.push(impulse.impulseType)
            }
        }
    }
    // Process any remaining undated conflicts after the timed evidence.
    const undated = reports.get(undefined)
    reports.delete(undefined)
    return undated ? [...reports.values(), undated] : reports.values()
}

// Preserve both time bounds when a live event and a list overlap. Later
// reports must supersede both, regardless of which arrived first.
function mergeClocks(previous, incoming) {
    if (!previous) { return incoming }
    if (!incoming) { return previous }
    return { time: Math.max(previous.time, incoming.time), event: Math.max(previous.event, incoming.event) }
}

export default class PanelState {
    constructor(initial) {
        this.data = { ...initial }
        this.times = new Map()
        this.unconfirmed = new Set()
        this.alarms = new Set(priority(initial.alarmInfo) ? [initial.alarmInfo.state] : [])
        if (validTime(initial.lastUpdate)) {
            for (const [key, value] of Object.entries(initial)) {
                if (validField(key, value)) { this.times.set(key, { time: initial.lastUpdate, event: initial.lastUpdate }) }
            }
        } else {
            delete this.data.lastUpdate
        }
    }

    // RingDevice has already merged the packet, even if it was out of order.
    // Track the time of each field actually observed. lastUpdate is diagnostic only.
    apply({ timestamp: groupTime, eventTime, isList, fields, dated, conflicts, alarms }) {
        const accepted = {}
        const modeTime = this.times.get('mode')?.time
        let lastUpdate = this.data.lastUpdate
        for (const key of Object.keys(fields)) {
            let value = fields[key]
            const timestamp = dated.has(key) ? groupTime : eventTime
            const clock = timestamp == null ? undefined : { time: timestamp, event: eventTime ?? timestamp }
            if (timestamp > (lastUpdate ?? -1)) { lastUpdate = timestamp }

            // A disarm supersedes an older armed snapshot's intrusion. Filter
            // only that signal, even when a simultaneous fire is listed second.
            if (isList && key === 'alarmInfo' && this.data.mode === 'none' && timestamp < modeTime &&
                ['all', 'some'].includes(fields.mode) && alarms.size) {
                alarms = new Set([...alarms].filter(state => !/burglar|entry-delay/.test(state)))
                if (!alarms.size) { continue }
                if (!alarms.has(value.state)) { value = { state: [...alarms][0] } }
            }
            const current = this.data[key]
            const previous = this.times.get(key)
            const changed = alarmFields.includes(key) && stateOf(current) !== stateOf(value)
            if (previous && clock && clock.time < previous.time && clock.event <= previous.event) { continue }

            // If the initial mode had no time, an older list cannot establish
            // a disarm during a more recent entry delay.
            const beforeEntry = isList && key === 'mode' && !previous && value === 'none' &&
                this.data.alarmInfo?.state === 'entry-delay' && timestamp < this.times.get('alarmInfo')?.time
            const ambiguous = previous && (!clock || clock.time <= previous.time || clock.event < previous.event)
            const conflict = conflicts.has(key) || beforeEntry || (ambiguous && changed)
            if (key === 'alarmInfo') {
                // Two conflicting active reports can affect different switches.
                // Keep both indications until a newer alarm report resolves them.
                if (conflict) {
                    for (const state of alarms) { this.alarms.add(state) }
                } else if (!ambiguous) {
                    this.alarms = alarms
                }
            }
            if (conflict) {
                this.unconfirmed.add(key)
                if (clock) { this.times.set(key, mergeClocks(previous, clock)) }
                if (priority(value) <= priority(current)) { continue }
            } else if (ambiguous) {
                // A matching live event can still add user metadata to a list.
                if (!clock || !alarmFields.includes(key)) { continue }
                this.times.set(key, mergeClocks(previous, clock))
                if (clock.time !== previous.time || isList) { continue }
            } else if (clock) {
                this.times.set(key, clock)
                this.unconfirmed.delete(key)
            } else if (changed && current !== undefined) {
                // Entirely untimed streams can only be processed in arrival order.
                this.unconfirmed.add(key)
            }
            accepted[key] = value
        }
        // Disarming ends the current exit delay. Record that cancellation so
        // a delayed arm cannot revive the timer on a subsequent arm.
        const delay = 'transitionDelayEndTimestamp'
        const delayTime = this.times.get(delay)
        const modeClock = this.times.get('mode')
        if (accepted.mode === 'none' && (!delayTime || modeClock?.time >= delayTime.time)) {
            accepted[delay] = null
            this.unconfirmed.delete(delay)
            if (modeClock) { this.times.set(delay, mergeClocks(delayTime, modeClock)) }
        }
        if (lastUpdate !== this.data.lastUpdate) { accepted.lastUpdate = lastUpdate }
        this.data = { ...this.data, ...accepted }
        return accepted
    }
}
