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

async function setup(t, initialMode) {
    t.mock.timers.enable({ apis: ['setTimeout'] })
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
    refresh(initialMode)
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
    utils.event.on('mqtt_publish', (topic, payload) => {
        if (topic === panel.entity.info.state_topic) { info.push(JSON.parse(payload)) }
        if (topic === panel.entity.alarm.state_topic) { states.push(payload) }
        if (topic === panel.entity.alarm.json_attributes_topic) { attributes.push(JSON.parse(payload)) }
    })
    panel.publishState()
    return { refresh, sendList, states, attributes, info, panel, location }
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
    assert.deepEqual(attributes.at(-1), { ...attributes[0], targetState: 'armed_away' })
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
    sendUpdate(location, [modeEvent('all')], 2000)
    await Promise.resolve()
    lookup.resolve([{ firstName: 'Earlier', lastName: 'User' }])
    await new Promise(resolve => setImmediate(resolve))
    assert.deepEqual(states, ['disarmed', 'armed_away'])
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
