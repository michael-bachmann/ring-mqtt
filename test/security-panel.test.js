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
    t.after(() => { utils.event = events })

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
    utils.event.on('mqtt_publish', (topic, payload) => {
        if (topic === panel.entity.alarm.state_topic) { states.push(payload) }
        if (topic === panel.entity.alarm.json_attributes_topic) { attributes.push(JSON.parse(payload)) }
    })
    panel.publishState()
    return { refresh, sendList, states, attributes, panel, location }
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
