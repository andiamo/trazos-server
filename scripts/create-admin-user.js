import '../server/load-env.js'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { randomBytes, scrypt as scryptCallback } from 'node:crypto'
import { promisify } from 'node:util'

const scrypt = promisify(scryptCallback)

export async function ensureAdminUsernameIndex(collection) {
    const keys = { username: 1 }
    const options = {
        unique: true,
        name: 'admin_users_username_idx'
    }

    try {
        await collection.createIndex(keys, options)
    } catch (err) {
        if (err?.code !== 85) throw err

        const existingIndexes = await collection.indexes()
        const matchingIndex = existingIndexes.find((index) => {
            return JSON.stringify(index.key) === JSON.stringify(keys) && index.unique === true
        })
        if (!matchingIndex) throw err
    }
}

export async function main(argv = process.argv.slice(2)) {
    const [username, password] = argv

    if (!username || !password) {
        console.error('Usage: npm run admin:user -- <username> <password>')
        process.exit(1)
    }

    const mongoUrl = process.env.MONGO_URL || 'mongodb://127.0.0.1:27017'
    const dbName = process.env.MONGO_DB_NAME || 'mongo_trazos'
    const { MongoClient } = await import('mongodb')
    const salt = randomBytes(16).toString('hex')
    const hash = await scrypt(password, salt, 64)
    const passwordHash = `${salt}:${hash.toString('hex')}`
    const client = new MongoClient(mongoUrl)

    try {
        await client.connect()
        const db = client.db(dbName)
        const collection = db.collection('admin_users')
        await ensureAdminUsernameIndex(collection)
        await collection.updateOne(
            { username },
            {
                $set: {
                    username,
                    passwordHash,
                    updatedAt: new Date()
                },
                $setOnInsert: {
                    createdAt: new Date()
                }
            },
            { upsert: true }
        )
        console.log(`Admin user "${username}" is ready in ${dbName}.admin_users`)
    } finally {
        await client.close()
    }
}

const isEntrypoint =
    process.argv[1] &&
    path.resolve(fileURLToPath(import.meta.url)) === path.resolve(process.argv[1])

if (isEntrypoint) {
    main().catch((err) => {
        console.error(err)
        process.exit(1)
    })
}
