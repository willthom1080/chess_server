// Runs the server on a spare port and checks the room rules: npm test
const assert = require('assert');
const { spawn } = require('child_process');
const { WebSocket } = require('ws');

const PORT = 18080;

class Client {
    constructor() {
        this.inbox = [];
        this.ws = new WebSocket(`ws://127.0.0.1:${PORT}`);
        this.ws.on('message', (m) => this.inbox.push(JSON.parse(m)));
        this.ws.on('error', () => {});
    }
    open() { return new Promise((ok, bad) => { this.ws.once('open', ok); this.ws.once('error', bad); }); }
    send(data) { this.ws.send(typeof data === 'string' ? data : JSON.stringify(data)); }
    async next() {
        for (let i = 0; i < 100; i++) {
            if (this.inbox.length) return this.inbox.shift();
            await new Promise((ok) => setTimeout(ok, 10));
        }
        throw new Error('No message arrived');
    }
    async quiet() {
        await new Promise((ok) => setTimeout(ok, 60));
        assert.deepStrictEqual(this.inbox, []);
    }
}

async function connect() {
    const client = new Client();
    await client.open();
    return client;
}

async function main() {
    let host = await connect();
    let guest = await connect();

    // Junk must not take the server down
    for (const junk of ['null', '5', '{', '{"type":"join_room","code":7}', '{"type":"relay"}']) guest.send(junk);
    assert.strictEqual((await guest.next()).reason, 'room_not_found');

    host.send({ type: 'create_room', version: 1 });
    const { code } = await host.next();
    assert.match(code, /^[A-Z0-9]{5}$/);

    // Different versions, including builds that send none
    guest.send({ type: 'join_room', code });
    assert.strictEqual((await guest.next()).reason, 'version_mismatch');

    guest.send({ type: 'join_room', code: code.toLowerCase(), version: 1 });
    assert.deepStrictEqual(await guest.next(), { type: 'room_joined', code });
    assert.deepStrictEqual(await host.next(), { type: 'opponent_joined' });

    const third = await connect();
    third.send({ type: 'join_room', code, version: 1 });
    assert.strictEqual((await third.next()).reason, 'room_full');

    // Relayed both ways, unchanged, and not echoed
    const packet = { type: 'relay', data: { type: 'lobby', mode: 'draft' } };
    host.send(packet);
    assert.deepStrictEqual(await guest.next(), packet);
    guest.send(packet);
    assert.deepStrictEqual(await host.next(), packet);
    guest.send({ type: 'player_left' }); // clients can't fake server messages
    await host.quiet();

    // The room outlives its guest, whether they leave or drop
    guest.send({ type: 'leave_room' });
    assert.deepStrictEqual(await host.next(), { type: 'player_left', closed: false });
    third.send({ type: 'join_room', code, version: 1 });
    await third.next();
    await host.next();
    third.ws.terminate();
    assert.deepStrictEqual(await host.next(), { type: 'player_left', closed: false });

    // ...but not its host
    guest.send({ type: 'join_room', code, version: 1 });
    await guest.next();
    await host.next();
    host.ws.close();
    assert.deepStrictEqual(await guest.next(), { type: 'player_left', closed: true });
    guest.send({ type: 'join_room', code, version: 1 });
    assert.strictEqual((await guest.next()).reason, 'room_not_found');

    // Builds without a lobby still work together
    const oldHost = await connect();
    oldHost.send({ type: 'create_room' });
    const oldCode = (await oldHost.next()).code;
    guest.send({ type: 'join_room', code: oldCode });
    await guest.next();
    await oldHost.next();
    for (const type of ['game_setup', 'move', 'resign']) {
        oldHost.send({ type });
        assert.deepStrictEqual(await guest.next(), { type });
    }
    // Joining your own room just closes it
    oldHost.send({ type: 'join_room', code: oldCode });
    assert.strictEqual((await oldHost.next()).reason, 'room_not_found');

    // A player who stops reading is dropped instead of filling the server's memory
    host = await connect();
    host.send({ type: 'create_room' });
    guest.send({ type: 'join_room', code: (await host.next()).code });
    await guest.next();
    await host.next();
    guest.ws._socket.pause();
    const big = { type: 'relay', data: 'x'.repeat(4000) };
    for (let i = 0; i < 5000; i++) host.send(big); // well past what the OS buffers
    assert.deepStrictEqual(await host.next(), { type: 'player_left', closed: false });
}

const server = spawn(process.execPath, [`${__dirname}/server.js`], { env: { ...process.env, PORT }, stdio: ['ignore', 'pipe', 'inherit'] });
server.stdout.once('data', () => main()
    .then(() => console.log('All room tests passed'), (err) => { console.error(err); process.exitCode = 1; })
    .finally(() => { server.kill(); setTimeout(() => process.exit(), 50); }));
