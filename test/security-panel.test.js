import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import test from 'node:test'
import { Location } from '../lib/ring-client/index.js'
import { firstValueFrom } from 'rxjs'
import SecurityPanel from '../devices/security-panel.js'
import utils from '../lib/utils.js'

function panelDocument(mode, fields = {}) {
    return {
        general: { v2: { zid: 'panel', deviceType: 'security-panel' } },
        device: { v1: { mode, ...fields } }
    }
}

async function setup(t, initialMode, initialFields, enablePanic = true) {
    t.mock.timers.enable({ apis: ['setTimeout'] })
    t.mock.method(utils, 'config', () => ({ ring_topic: 'test', enable_panic: enablePanic }))
    const events = utils.event
    utils.event = new EventEmitter()
    t.after(() => {
        utils.event = events
        t.mock.timers.tick(0)
    })

    const location = new Location({ location_id: 'home' }, [], [], [], {
        hasHubs: true, hasAlarmBaseStation: true
    })
    location.assets = [{ uuid: 'base' }]
    location.getHistory = async () => []
    const sendList = body => location.onMessage.next({ msg: 'DeviceInfoDocGetList', src: 'base', body })
    const refresh = (mode, fields) => sendList([panelDocument(mode, fields)])
    refresh(initialMode, initialFields)
    const [device] = await firstValueFrom(location.onDevices)
    t.after(() => {
        device.unsubscribe()
        location.unsubscribe()
    })
    const panel = new SecurityPanel({ device })
    await panel.publishDiscovery()
    panel.availabilityState = 'online'

    const states = []
    const attributes = []
    const info = []
    const switches = {}
    utils.event.on('mqtt_publish', (topic, payload) => {
        for (const key of ['siren', 'police', 'fire']) {
            if (topic === panel.entity[key]?.state_topic) { switches[key] = payload }
        }
        if (topic === panel.entity.info.state_topic) { info.push(JSON.parse(payload)) }
        if (topic === panel.entity.alarm.state_topic) { states.push(payload) }
        if (topic === panel.entity.alarm.json_attributes_topic) { attributes.push(JSON.parse(payload)) }
    })
    panel.publishState()
    return { refresh, sendList, states, attributes, info, switches, panel, location }
}

test('a device list refresh recovers a missed disarm only once', async t => {
    const { refresh, states, attributes } = await setup(t, 'some')
    refresh('none')
    refresh('none')
    assert.deepEqual(states, ['armed_home', 'disarmed'])
    assert.equal(attributes.at(-1).targetState, 'disarmed')
})

test('a missed arm updates the target without inventing event history', async t => {
    const { refresh, states, attributes } = await setup(t, 'none')
    refresh('all')
    assert.deepEqual(states, ['disarmed', 'armed_away'])
    assert.deepEqual(attributes.at(-1), { ...attributes[0], targetState: 'armed_away', unconfirmedFields: ['mode'] })
})

test('ignore other devices and unknown modes when reconciling a list', async t => {
    const { sendList, refresh, states } = await setup(t, 'some')
    const other = panelDocument('none')
    other.general.v2.zid = 'other'
    sendList([other])
    refresh('unsupported')
    assert.deepEqual(states, ['armed_home'])
    sendList([other, panelDocument('none')])
    assert.deepEqual(states, ['armed_home', 'disarmed'])
})

test('a list received offline is reflected in the next full publish', async t => {
    const { panel, refresh, states, attributes } = await setup(t, 'none')
    panel.offline()
    refresh('some')
    assert.deepEqual(states, ['disarmed'])
    panel.availabilityState = 'online'
    panel.publishState()
    assert.deepEqual(states, ['disarmed', 'armed_home'])
    assert.equal(attributes.at(-1).targetState, 'armed_home')
})

test('a refresh during an exit delay reports arming until the delay ends', async t => {
    const { refresh, states, attributes } = await setup(t, 'none')
    refresh('all', { transitionDelayEndTimestamp: Date.now() + 60000 })
    assert.deepEqual(states, ['disarmed', 'arming'])
    assert.equal(attributes.at(-1).targetState, 'armed_away')
    refresh('all', { transitionDelayEndTimestamp: 0 })
    assert.deepEqual(states, ['disarmed', 'arming', 'armed_away'])
})

test('the underlying mode does not override an entry delay or triggered alarm', async t => {
    const { refresh, states } = await setup(t, 'all')
    refresh('all', { alarmInfo: { state: 'entry-delay' } })
    refresh('all', { alarmInfo: { state: 'burglar-alarm' } })
    assert.deepEqual(states, ['armed_away', 'pending', 'triggered'])
})

test('a live mode event still publishes once with its original metadata', async t => {
    const { location, states, attributes, refresh } = await setup(t, 'some')
    const body = panelDocument('none')
    body.impulse = { v1: [{ impulseType: 'security-panel.mode-switched.none' }] }
    const timestamp = Date.UTC(2025, 0, 1)
    location.onDataUpdate.next({
        datatype: 'DeviceInfoDocType', body: [body],
        context: { eventOccurredTsMs: timestamp, initiatingEntityType: 'keypad' }
    })
    await Promise.resolve()
    refresh('none')
    assert.deepEqual(states, ['armed_home', 'disarmed'])
    assert.equal(attributes.at(-1).lastDisarmedTime, new Date(timestamp).toISOString())
})

function sendUpdate(location, body, eventOccurredTsMs) {
    location.onDataUpdate.next({
        datatype: 'DeviceInfoDocType', body,
        context: { eventOccurredTsMs, initiatingEntityType: 'keypad' }
    })
}

test('a batch without an impulse can carry the panel change after another device', async t => {
    const { location, states, attributes } = await setup(t, 'some')
    const other = panelDocument('all')
    other.general.v2.zid = 'other'
    const docs = [other, panelDocument('none')]
    sendUpdate(location, docs, 2000)
    sendUpdate(location, docs, 2000)
    assert.deepEqual(states, ['armed_home', 'disarmed'])
    assert.deepEqual(attributes.at(-1), { ...attributes[0], targetState: 'disarmed' })
})

function modeEvent(mode, fields) {
    const doc = panelDocument(mode, fields)
    doc.impulse = { v1: [{ impulseType: 'security-panel.mode-switched.' + mode }] }
    return doc
}

test('a delayed list cannot undo a newer arm, including on a later full publish', async t => {
    const { location, panel, refresh, states, attributes } = await setup(t, 'some')
    sendUpdate(location, [modeEvent('all')], 3000)
    await Promise.resolve()
    refresh('none', { lastUpdate: 1000 })
    assert.deepEqual(states, ['armed_home', 'armed_away'])
    panel.publishState()
    assert.equal(states.at(-1), 'armed_away')
    assert.equal(attributes.at(-1).targetState, 'armed_away')
})

test('older, conflicting same-time and undated snapshots cannot undo a live disarm', async t => {
    const { panel, location, refresh, states } = await setup(t, 'all')
    sendUpdate(location, [modeEvent('none', { lastUpdate: 3000 })], 3000)
    await Promise.resolve()
    refresh('all', { lastUpdate: 2000, alarmInfo: { state: 'entry-delay' } })
    refresh('all', { lastUpdate: 3000 })
    refresh('some')
    panel.publishState()
    assert.deepEqual(states, ['armed_away', 'disarmed', 'disarmed'])
    refresh('some', { lastUpdate: 4000 })
    assert.equal(states.at(-1), 'armed_home')
})

test('a delayed list cannot win while the live event is resolving the user', async t => {
    const { location, refresh, panel, states, attributes } = await setup(t, 'all')
    const lookup = Promise.withResolvers()
    location.restClient = { request: () => lookup.promise }
    location.onDataUpdate.next({
        datatype: 'DeviceInfoDocType', body: [modeEvent('none')],
        context: { eventOccurredTsMs: 3000, initiatingEntityType: 'user', initiatingEntityId: '1' }
    })
    refresh('all', { lastUpdate: 1000 })
    lookup.resolve([{ firstName: 'Test', lastName: 'User' }])
    await new Promise(resolve => setImmediate(resolve))
    assert.deepEqual(states, ['armed_away', 'disarmed'])
    assert.equal(attributes.at(-1).lastDisarmedBy, 'Test User')
    panel.publishState()
    assert.equal(states.at(-1), 'disarmed')
})

test('stale batches and incomplete data cannot corrupt a republish', async t => {
    const { location, refresh, panel, states, attributes } = await setup(t, 'none')
    refresh('all', { lastUpdate: 5000 })
    sendUpdate(location, [panelDocument('none', { lastUpdate: 4000 })], 6000)
    sendUpdate(location, [panelDocument('unsupported')], 7000)
    panel.publishState()
    assert.deepEqual(states, ['disarmed', 'armed_away', 'armed_away'])
    assert.equal(attributes.at(-1).targetState, 'armed_away')
})

test('a delayed name lookup cannot replay a superseded mode or replace newer metadata', async t => {
    const { location, states, attributes } = await setup(t, 'none')
    const lookup = Promise.withResolvers()
    location.restClient = { request: () => lookup.promise }
    location.onDataUpdate.next({
        datatype: 'DeviceInfoDocType', body: [modeEvent('some')],
        context: { eventOccurredTsMs: 1000, initiatingEntityType: 'user', initiatingEntityId: '1' }
    })
    assert.deepEqual(states, ['disarmed', 'armed_home'])
    sendUpdate(location, [modeEvent('all')], 2000)
    await Promise.resolve()
    lookup.resolve([{ firstName: 'Earlier', lastName: 'User' }])
    await new Promise(resolve => setImmediate(resolve))
    assert.deepEqual(states, ['disarmed', 'armed_home', 'armed_away'])
    assert.equal(attributes.at(-1).lastArmedTime, new Date(2000).toISOString())
    assert.equal(attributes.at(-1).lastArmedBy, 'keypad')
})

test('a same-tick stale list cannot change the state or the scheduled diagnostic publish', async t => {
    const { location, refresh, panel, states, info } = await setup(t, 'all')
    const event = modeEvent('none')
    const timestamp = Date.UTC(2025, 0, 1)
    event.general.v2.lastUpdate = timestamp
    sendUpdate(location, [event], timestamp)
    refresh('all', { lastUpdate: timestamp - 1000, alarmInfo: { state: 'burglar-alarm' } })
    await Promise.resolve()
    await panel.publishAttributes()
    assert.deepEqual(states, ['armed_away', 'disarmed'])
    assert.equal(info.at(-1).lastUpdate, utils.getISOTime(timestamp))
    assert.equal(info.at(-1).alarmState, 'all-clear')
})

test('a partial update with a null timestamp cannot erase the last known update time', async t => {
    const { refresh, panel, states } = await setup(t, 'none')
    refresh('all', { lastUpdate: 3000 })
    refresh(undefined, { lastUpdate: null })
    refresh('none', { lastUpdate: 1000 })
    panel.publishState()
    assert.deepEqual(states, ['disarmed', 'armed_away', 'armed_away'])
})

test('impulses on a list are not live events and cannot break a timestamp tie', async t => {
    const { location, sendList, states } = await setup(t, 'none')
    sendUpdate(location, [modeEvent('all')], 3000)
    await Promise.resolve()
    sendList([modeEvent('none', { lastUpdate: 3000 })])
    await Promise.resolve()
    assert.deepEqual(states, ['disarmed', 'armed_away'])
})

test('a batch can include multiple partial documents for the same panel', async t => {
    const { location, states } = await setup(t, 'all')
    const info = panelDocument(undefined, { siren: { state: 'off' } })
    const mode = panelDocument('none')
    sendUpdate(location, [info, mode], 3000)
    assert.deepEqual(states, ['armed_away', 'disarmed'])
})

test('a partial alarm clear returns to the last accepted mode after a stale list', async t => {
    const { location, states, refresh } = await setup(t, 'all')
    sendUpdate(location, [panelDocument(undefined, { alarmInfo: { state: 'entry-delay' } })], 3000)
    refresh('none', { lastUpdate: 1000 })
    sendUpdate(location, [panelDocument(undefined, { alarmInfo: null })], 4000)
    assert.deepEqual(states, ['armed_away', 'pending', 'armed_away'])
})

test('a live event later in a batch uses the same merged fields as the Ring client', async t => {
    const { location, states, attributes } = await setup(t, 'some')
    const other = panelDocument('some')
    other.general.v2.zid = 'other'
    const event = modeEvent('none')
    event.device.v1 = { zid: 'panel' }
    event.general.v2 = { mode: 'none', lastUpdate: 3000 }
    sendUpdate(location, [other, event], 3000)
    await Promise.resolve()
    assert.deepEqual(states, ['armed_home', 'disarmed'])
    assert.equal(attributes.at(-1).lastDisarmedBy, 'keypad')
})

function partial(fields) {
    return { general: { v2: { zid: 'panel' } }, device: { v1: fields } }
}

test('a later battery reading cannot suppress a delayed alarm, siren or panic status', async t => {
    const { location, panel, states, switches, info } = await setup(t, 'all', { lastUpdate: 1000 })
    sendUpdate(location, [partial({ batteryLevel: 80 })], 3000)
    sendUpdate(location, [partial({ alarmInfo: { state: 'burglar-alarm' }, siren: { state: 'on' } })], 2000)
    assert.deepEqual(states, ['armed_away', 'triggered'])
    assert.deepEqual(switches, { siren: 'ON', police: 'ON', fire: 'OFF' })
    panel.publishState()
    assert.equal(states.at(-1), 'triggered')
    assert.equal(info.at(-1).lastUpdate, utils.getISOTime(3000))
    assert.equal(info.at(-1).batteryLevel, 80)
})

test('partial diagnostics and an invalid mode cannot suppress a delayed arm', async t => {
    const { location, panel, states } = await setup(t, 'none', { lastUpdate: 1000 })
    sendUpdate(location, [partial({ commStatus: 'ok' })], 3000)
    sendUpdate(location, [panelDocument('unsupported')], 4000)
    sendUpdate(location, [modeEvent('all')], 2000)
    await Promise.resolve()
    assert.deepEqual(states, ['disarmed', 'armed_away'])
    panel.publishState()
    assert.equal(states.at(-1), 'armed_away')
})

test('a mode can arrive separately at the same time as a status-only packet', async t => {
    const { location, states, refresh } = await setup(t, 'none', { lastUpdate: 1000 })
    sendUpdate(location, [partial({ commStatus: 'ok' })], 3000)
    sendUpdate(location, [panelDocument('all')], 3000)
    sendUpdate(location, [partial({ batteryLevel: 57 })], 4000)
    refresh('some', { lastUpdate: 4000 })
    assert.deepEqual(states, ['disarmed', 'armed_away', 'armed_home'])
})

test('a delayed mode updates the target under an active alarm without clearing it', async t => {
    const { location, states, attributes } = await setup(t, 'none', { lastUpdate: 1000 })
    sendUpdate(location, [partial({ alarmInfo: { state: 'burglar-alarm' } })], 3000)
    sendUpdate(location, [modeEvent('all')], 2000)
    assert.equal(attributes.at(-1).targetState, 'armed_away')
    sendUpdate(location, [partial({ alarmInfo: null })], 4000)
    assert.deepEqual(states, ['disarmed', 'triggered', 'armed_away'])
})

for (const reverse of [false, true]) {
    test('a split fire alarm publishes once without a transient disarm, mode ' + (reverse ? 'last' : 'first'), async t => {
        const { location, states, switches } = await setup(t, 'all')
        const parts = [panelDocument('none'), partial({ alarmInfo: { state: 'fire-alarm' } })]
        sendUpdate(location, reverse ? parts.reverse() : parts, 3000)
        assert.deepEqual(states, ['armed_away', 'triggered'])
        assert.equal(switches.fire, 'ON')
    })
}

test('a batch preserves distinct timed events and ignores other panels', async t => {
    const { location, states } = await setup(t, 'none')
    const other = panelDocument('none', { alarmInfo: { state: 'fire-alarm' } })
    other.general.v2.zid = 'other'
    sendUpdate(location, [panelDocument('some', { lastUpdate: 1000 }), other,
        partial({ lastUpdate: 1000, batteryLevel: 90 }), panelDocument('all', { lastUpdate: 2000 })], 2000)
    assert.deepEqual(states, ['disarmed', 'armed_home', 'armed_away'])
})

test('a stalled lookup cannot delay arming or the end of the exit delay', async t => {
    const { location, states, attributes } = await setup(t, 'none')
    const lookup = Promise.withResolvers()
    location.restClient = { request: () => lookup.promise }
    let now = 1000
    t.mock.method(Date, 'now', () => now)
    const event = modeEvent('all', { transitionDelayEndTimestamp: 31000 })
    location.onDataUpdate.next({
        datatype: 'DeviceInfoDocType', body: [event],
        context: { eventOccurredTsMs: now, initiatingEntityType: 'user', initiatingEntityId: '1' }
    })
    assert.deepEqual(states, ['disarmed', 'arming'])
    now = 31000
    t.mock.timers.tick(30000)
    assert.deepEqual(states, ['disarmed', 'arming', 'armed_away'])
    lookup.resolve([{ firstName: 'Test', lastName: 'User' }])
    await new Promise(resolve => setImmediate(resolve))
    assert.deepEqual(states, ['disarmed', 'arming', 'armed_away'])
    assert.equal(attributes.at(-1).lastArmedBy, 'Test User')
})

test('a replaced exit delay expires only once and a disarm cancels it', async t => {
    const { location, states } = await setup(t, 'none')
    let now = 1000
    t.mock.method(Date, 'now', () => now)
    sendUpdate(location, [panelDocument('all', { transitionDelayEndTimestamp: 11000 })], 1000)
    sendUpdate(location, [partial({ transitionDelayEndTimestamp: 21000 })], 2000)
    now = 11000
    t.mock.timers.tick(10000)
    assert.deepEqual(states, ['disarmed', 'arming'])
    sendUpdate(location, [panelDocument('none')], 12000)
    now = 21000
    t.mock.timers.tick(10000)
    assert.deepEqual(states, ['disarmed', 'arming', 'disarmed'])
})

test('untimed and equal-time impulses cannot reverse a dated arm or replace its history', async t => {
    const { location, states, refresh, panel, attributes } = await setup(t, 'none')
    sendUpdate(location, [modeEvent('all')], 3000)
    await Promise.resolve()
    sendUpdate(location, [modeEvent('none')])
    sendUpdate(location, [modeEvent('none', { lastUpdate: 3000 })], 2000)
    await Promise.resolve()
    assert.deepEqual(attributes.at(-1).unconfirmedFields, ['mode'])
    refresh('all', { lastUpdate: 3000 })
    panel.publishState()
    assert.deepEqual(states, ['disarmed', 'armed_away', 'armed_away'])
    assert.equal(attributes.at(-1).lastDisarmedTime, attributes[0].lastDisarmedTime)
    refresh('none', { lastUpdate: 4000 })
    assert.deepEqual(attributes.at(-1).unconfirmedFields, [])
    assert.equal(states.at(-1), 'disarmed')
})

test('untimed, tied or invalid clears cannot silence a dated trigger or siren', async t => {
    const { location, panel, states, switches, attributes } = await setup(t, 'none')
    sendUpdate(location, [partial({ alarmInfo: { state: 'fire-alarm' }, siren: { state: 'on' } })], 3000)
    for (const time of [undefined, 3000]) {
        sendUpdate(location, [partial({ alarmInfo: null, siren: { state: 'off' } })], time)
    }
    sendUpdate(location, [partial({ alarmInfo: {}, siren: {} })], 5000)
    panel.publishState()
    assert.equal(states.at(-1), 'triggered')
    assert.equal(switches.siren, 'ON')
    assert.deepEqual(attributes.at(-1).unconfirmedFields, ['alarmInfo', 'siren'])
    sendUpdate(location, [partial({ alarmInfo: null, siren: { state: 'off' } })], 4000)
    assert.equal(states.at(-1), 'disarmed')
    assert.equal(switches.siren, 'OFF')
    assert.deepEqual(attributes.at(-1).unconfirmedFields, [])
})

test('a conflicting same-time list cannot choose a disarm by record order', async t => {
    const { sendList, panel, states, attributes } = await setup(t, 'some')
    sendList([panelDocument('all', { lastUpdate: 3000 }), panelDocument('none', { lastUpdate: 3000 })])
    panel.publishState()
    assert.deepEqual(states, ['armed_home', 'armed_home'])
    assert.deepEqual(attributes.at(-1).unconfirmedFields, ['mode'])
})

test('a trigger takes priority over an exit delay, even with panic entities disabled', async t => {
    const { location, states, switches } = await setup(t, 'none', {}, false)
    sendUpdate(location, [panelDocument('all', { transitionDelayEndTimestamp: Date.now() + 60000 })], 1000)
    sendUpdate(location, [partial({ alarmInfo: { state: 'fire-alarm' } })], 2000)
    assert.deepEqual(states, ['disarmed', 'arming', 'triggered'])
    assert.deepEqual(switches, { siren: 'OFF' })
})

test('command verification uses the same accepted mode as MQTT after a stale list', async t => {
    const { location, panel, refresh } = await setup(t, 'none')
    sendUpdate(location, [modeEvent('all')], 3000)
    refresh('none', { lastUpdate: 2000 })
    t.mock.method(utils, 'sleep', async () => {})
    location.armAway = async () => {}
    location.disarm = async () => {}
    assert.equal(await panel.trySetAlarmMode('arm_away', []), true)
    assert.equal(await panel.trySetAlarmMode('disarm', []), 'unconfirmed')
})

test('a list between the document and event times cannot silently undo an arm', async t => {
    const { location, refresh, states, attributes } = await setup(t, 'none')
    sendUpdate(location, [modeEvent('all', { lastUpdate: 2000 })], 4000)
    refresh('none', { lastUpdate: 3000 })
    assert.deepEqual(states, ['disarmed', 'armed_away'])
    assert.deepEqual(attributes.at(-1).unconfirmedFields, ['mode'])
    refresh('none', { lastUpdate: 5000 })
    assert.equal(states.at(-1), 'disarmed')
    assert.deepEqual(attributes.at(-1).unconfirmedFields, [])
})

test('an ambiguous mode is not treated as successful command confirmation', async t => {
    const { location, panel } = await setup(t, 'none', { lastUpdate: 3000 })
    sendUpdate(location, [modeEvent('some')], 3000)
    t.mock.method(utils, 'sleep', async () => {})
    location.disarm = async () => {}
    assert.equal(await panel.trySetAlarmMode('disarm', []), 'unconfirmed')
})

test('a disarm ends the old exit delay even if a new arm arrives before it expires', async t => {
    const { location, states } = await setup(t, 'none')
    sendUpdate(location, [panelDocument('all', { transitionDelayEndTimestamp: Date.now() + 60000 })], 1000)
    sendUpdate(location, [panelDocument('none')], 2000)
    sendUpdate(location, [panelDocument('some')], 3000)
    assert.deepEqual(states, ['disarmed', 'arming', 'disarmed', 'armed_home'])
})

test('matching live metadata after a list enriches the mode without a duplicate state', async t => {
    const { location, states, attributes, refresh } = await setup(t, 'none')
    refresh('all', { lastUpdate: 3000 })
    sendUpdate(location, [modeEvent('all')], 3000)
    assert.deepEqual(states, ['disarmed', 'armed_away'])
    assert.equal(attributes.at(-1).lastArmedBy, 'keypad')
})

test('a telemetry timestamp cannot prevent a delayed list reporting an active alarm', async t => {
    const { location, states, refresh } = await setup(t, 'none', { lastUpdate: 1000 })
    sendUpdate(location, [partial({ batteryLevel: 50 })], 5000)
    refresh('none', { lastUpdate: 2000, alarmInfo: { state: 'fire-alarm' } })
    assert.deepEqual(states, ['disarmed', 'triggered'])
})

test('an undated mode with a conflicting undated report is marked as unconfirmed', async t => {
    const { location, states, attributes } = await setup(t, 'none')
    sendUpdate(location, [modeEvent('some')])
    sendUpdate(location, [modeEvent('none')])
    assert.deepEqual(states, ['disarmed', 'armed_home', 'disarmed'])
    assert.deepEqual(attributes.at(-1).unconfirmedFields, ['mode'])
})

test('a clear-only packet cannot suppress a delayed list with a newer mode', async t => {
    const { location, states, refresh, panel } = await setup(t, 'none', { lastUpdate: 1000 })
    sendUpdate(location, [partial({ alarmInfo: null })], 3000)
    refresh('all', { lastUpdate: 2000 })
    panel.publishState()
    assert.deepEqual(states, ['disarmed', 'armed_away', 'armed_away'])
})

test('a stale mode in a list cannot mask independent fire and siren updates', async t => {
    const { location, states, switches, refresh, attributes } = await setup(t, 'none', { lastUpdate: 1000 })
    sendUpdate(location, [panelDocument('all')], 3000)
    refresh('none', { lastUpdate: 2000, alarmInfo: { state: 'fire-alarm' }, siren: { state: 'on' } })
    assert.deepEqual(states, ['disarmed', 'armed_away', 'triggered'])
    assert.equal(attributes.at(-1).targetState, 'armed_away')
    assert.equal(switches.siren, 'ON')
    assert.equal(switches.fire, 'ON')
})

for (const listFirst of [true, false]) {
    test('matching lists and events retain both clocks, list ' + (listFirst ? 'first' : 'last'), async t => {
        const { location, refresh, states, attributes } = await setup(t, 'none')
        if (listFirst) { refresh('all', { lastUpdate: 2000 }) }
        sendUpdate(location, [modeEvent('all', { lastUpdate: 2000 })], 4000)
        if (!listFirst) { refresh('all', { lastUpdate: 2000 }) }
        refresh('none', { lastUpdate: 3000 })
        assert.deepEqual(states, ['disarmed', 'armed_away'])
        assert.deepEqual(attributes.at(-1).unconfirmedFields, ['mode'])
    })
}

test('a delayed arm cannot resurrect a canceled exit timer on the next arm', async t => {
    const { location, states } = await setup(t, 'all')
    sendUpdate(location, [panelDocument('none')], 3000)
    sendUpdate(location, [panelDocument('all', { transitionDelayEndTimestamp: Date.now() + 60000 })], 2000)
    sendUpdate(location, [panelDocument('some')], 4000)
    assert.deepEqual(states, ['armed_away', 'disarmed', 'armed_home'])
})

test('changing the active alarm type refreshes diagnostics and switches together', async t => {
    const { location, states, info, switches } = await setup(t, 'all')
    sendUpdate(location, [partial({ alarmInfo: { state: 'burglar-alarm' } })], 2000)
    sendUpdate(location, [partial({ alarmInfo: { state: 'fire-alarm' } })], 3000)
    assert.deepEqual(states, ['armed_away', 'triggered'])
    assert.equal(info.at(-1).alarmState, 'fire-alarm')
    assert.equal(switches.fire, 'ON')
    assert.equal(switches.police, 'OFF')
})

test('an undated fragment belongs to the sole dated panel report in the batch', async t => {
    const { location, states } = await setup(t, 'all')
    sendUpdate(location, [panelDocument('none', { lastUpdate: 2000 }),
        partial({ alarmInfo: { state: 'fire-alarm' } })], 3000)
    assert.deepEqual(states, ['armed_away', 'triggered'])
})

test('an alarm accepted despite conflicting clocks retains its newer document time', async t => {
    const { location, states, switches, refresh } = await setup(t, 'none',
        { lastUpdate: 1000, alarmInfo: null, siren: { state: 'off' } })
    sendUpdate(location, [partial({ lastUpdate: 4000, alarmInfo: { state: 'fire-alarm' }, siren: { state: 'on' } })], 500)
    refresh('none', { lastUpdate: 3000, alarmInfo: null, siren: { state: 'off' } })
    assert.deepEqual(states, ['disarmed', 'triggered'])
    assert.equal(switches.siren, 'ON')
})

test('a contradictory clear cannot claim who cleared a still-active alarm', async t => {
    const { location, states, attributes } = await setup(t, 'all')
    const clear = partial({ alarmInfo: null })
    clear.impulse = { v1: [{ impulseType: 'security-panel.alarm-cleared' }] }
    sendUpdate(location, [clear, partial({ alarmInfo: { state: 'fire-alarm' } })], 2000)
    assert.equal(states.at(-1), 'triggered')
    assert.equal(attributes.at(-1).alarmClearedBy, attributes[0].alarmClearedBy)
    assert.deepEqual(attributes.at(-1).unconfirmedFields, ['alarmInfo'])
    sendUpdate(location, [clear], 3000)
    assert.equal(states.at(-1), 'armed_away')
    assert.equal(attributes.at(-1).alarmClearedBy, 'keypad')
    assert.deepEqual(attributes.at(-1).unconfirmedFields, [])
})

test('overlapping clock evidence cannot be erased by an intermediate clear', async t => {
    const { location, states, switches, attributes, refresh } = await setup(t, 'none')
    refresh('none', { alarmInfo: null, siren: { state: 'off' }, lastUpdate: 2000 })
    sendUpdate(location, [partial({ lastUpdate: 2000, alarmInfo: { state: 'fire-alarm' }, siren: { state: 'on' } })], 4000)
    refresh('none', { lastUpdate: 3000, alarmInfo: null, siren: { state: 'off' } })
    assert.equal(states.at(-1), 'triggered')
    assert.equal(switches.siren, 'ON')
    assert.deepEqual(attributes.at(-1).unconfirmedFields, ['alarmInfo', 'siren'])
    refresh('none', { lastUpdate: 5000, alarmInfo: null, siren: { state: 'off' } })
    assert.equal(states.at(-1), 'disarmed')
    assert.equal(switches.siren, 'OFF')
})

test('a conflicting event retains both time bounds until a new report resolves it', async t => {
    const { location, states, refresh, attributes } = await setup(t, 'none')
    sendUpdate(location, [modeEvent('all', { lastUpdate: 4000 })], 2000)
    refresh('none', { lastUpdate: 3000 })
    assert.deepEqual(attributes.at(-1).unconfirmedFields, ['mode'])
    sendUpdate(location, [modeEvent('none', { lastUpdate: 4000 })], 6000)
    refresh('none', { lastUpdate: 5000 })
    assert.deepEqual(states, ['disarmed', 'armed_away'])
    assert.deepEqual(attributes.at(-1).unconfirmedFields, ['mode'])
    refresh('none', { lastUpdate: 7000 })
    assert.deepEqual(attributes.at(-1).unconfirmedFields, [])
    assert.equal(states.at(-1), 'disarmed')
})

test('an ambiguous command result stops retries without claiming success', async t => {
    const { location, panel } = await setup(t, 'none', { lastUpdate: 3000 })
    sendUpdate(location, [modeEvent('some')], 3000)
    const disarm = t.mock.fn(async () => { throw new Error('Simulated rejection') })
    location.disarm = disarm
    t.mock.method(utils, 'sleep', async () => {})
    await panel.setAlarmMode('disarm')
    assert.equal(disarm.mock.callCount(), 1)
})

test('a rejected command cannot be confirmed by a pre-existing matching mode', async t => {
    const { location, panel } = await setup(t, 'none')
    location.disarm = async () => { throw new Error('Simulated rejection') }
    t.mock.method(utils, 'sleep', async () => {})
    assert.equal(await panel.trySetAlarmMode('disarm', []), 'unconfirmed')
})

test('a real client disarm receives a newer clear before its list and sends only one request', async t => {
    const { location, panel, states, refresh } = await setup(t, 'all', { lastUpdate: 1000 })
    t.mock.method(utils, 'sleep', () => new Promise(resolve => setImmediate(resolve)))
    location.securityPanel = panel.device
    const requests = []
    location.sendMessage = async packet => {
        requests.push(packet.body[0].command.v1[0].data.mode)
        sendUpdate(location, [partial({ alarmInfo: null })], 3000)
        refresh('none', { lastUpdate: 2000 })
    }
    await panel.setAlarmMode('disarm')
    assert.deepEqual(requests, ['none'])
    assert.deepEqual(states, ['armed_away', 'disarmed'])
})

test('separate untimed alarm updates expose the uncertainty of a clear', async t => {
    const { location, attributes } = await setup(t, 'none')
    sendUpdate(location, [partial({ alarmInfo: { state: 'fire-alarm' }, siren: { state: 'on' } })])
    sendUpdate(location, [partial({ alarmInfo: null, siren: { state: 'off' } })])
    assert.deepEqual(attributes.at(-1).unconfirmedFields, ['alarmInfo', 'siren'])
})

test('conflicting simultaneous active alarms retain both indications until resolved', async t => {
    const { location, switches, attributes, states } = await setup(t, 'all')
    const fire = partial({ alarmInfo: { state: 'fire-alarm' } })
    const burglary = partial({ alarmInfo: { state: 'burglar-alarm' } })
    sendUpdate(location, [burglary, fire], 2000)
    assert.equal(states.at(-1), 'triggered')
    assert.equal(switches.fire, 'ON')
    assert.equal(switches.police, 'ON')
    assert.deepEqual(attributes.at(-1).unconfirmedFields, ['alarmInfo'])
    sendUpdate(location, [fire], 3000)
    assert.equal(switches.fire, 'ON')
    assert.equal(switches.police, 'OFF')
    assert.deepEqual(attributes.at(-1).unconfirmedFields, [])
    sendUpdate(location, [burglary], 3000)
    assert.equal(switches.fire, 'ON')
    assert.equal(switches.police, 'ON')
    sendUpdate(location, [partial({ alarmInfo: null })], 4000)
    assert.equal(switches.fire, 'OFF')
    assert.equal(switches.police, 'OFF')
})

test('a dated battery cannot timestamp an undated disarm, alarm clear or silent siren', async t => {
    const { location, states, sendList, switches, attributes, panel } = await setup(t, 'none')
    sendUpdate(location, [panelDocument('all', { alarmInfo: { state: 'fire-alarm' }, siren: { state: 'on' } })], 3000)
    sendList([partial({ lastUpdate: 4000, batteryLevel: 32 }),
        panelDocument('none', { alarmInfo: null, siren: { state: 'off' } })])
    panel.publishState()
    assert.deepEqual(states, ['disarmed', 'triggered', 'triggered'])
    assert.equal(attributes.at(-1).targetState, 'armed_away')
    assert.deepEqual(attributes.at(-1).unconfirmedFields, ['alarmInfo', 'mode', 'siren'])
    assert.equal(switches.siren, 'ON')
    assert.equal(switches.fire, 'ON')
})

test('an undated live mode uses event time even alongside an older telemetry document', async t => {
    const { location, states, refresh } = await setup(t, 'none')
    sendUpdate(location, [modeEvent('all')], 3000)
    sendUpdate(location, [partial({ lastUpdate: 2000, batteryLevel: 32 }), panelDocument('none')], 4000)
    refresh('some', { lastUpdate: 3500 })
    assert.deepEqual(states, ['disarmed', 'armed_away', 'disarmed'])
})

for (const reverse of [false, true]) {
    test('an old intrusion cannot hide a simultaneous fire after disarming, fire ' + (reverse ? 'first' : 'last'), async t => {
        const { location, states, sendList, switches, info } = await setup(t, 'all')
        sendUpdate(location, [modeEvent('none')], 3000)
        const docs = ['burglar-alarm', 'fire-alarm'].map(state => panelDocument('all',
            { lastUpdate: 2000, alarmInfo: { state }, siren: { state: 'on' } }))
        sendList(reverse ? docs.reverse() : docs)
        assert.deepEqual(states, ['armed_away', 'disarmed', 'triggered'])
        assert.equal(switches.fire, 'ON')
        assert.equal(switches.police, 'OFF')
        assert.equal(info.at(-1).alarmState, 'fire-alarm')
    })
}
