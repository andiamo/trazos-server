import test from 'node:test'
import assert from 'node:assert/strict'
import { ensureAdminUsernameIndex } from './create-admin-user.js'

test('ensureAdminUsernameIndex creates admin_users_username_idx with unique option', async () => {
    const calls = []
    const collection = {
        async createIndex(keys, options) {
            calls.push({ keys, options })
        },
        async indexes() {
            return []
        }
    }

    await ensureAdminUsernameIndex(collection)

    assert.deepEqual(calls, [
        {
            keys: { username: 1 },
            options: { unique: true, name: 'admin_users_username_idx' }
        }
    ])
})

test('ensureAdminUsernameIndex ignores code 85 when unique username index already exists', async () => {
    const collection = {
        async createIndex() {
            const err = new Error('Index already exists with a different name')
            err.code = 85
            throw err
        },
        async indexes() {
            return [
                { key: { _id: 1 }, name: '_id_' },
                { key: { username: 1 }, name: 'username_1', unique: true }
            ]
        }
    }

    await assert.doesNotReject(() => ensureAdminUsernameIndex(collection))
})

test('ensureAdminUsernameIndex rethrows code 85 if existing username index is not unique', async () => {
    const collection = {
        async createIndex() {
            const err = new Error('Index already exists with a different name')
            err.code = 85
            throw err
        },
        async indexes() {
            return [{ key: { username: 1 }, name: 'username_1' }]
        }
    }

    await assert.rejects(() => ensureAdminUsernameIndex(collection), { code: 85 })
})
