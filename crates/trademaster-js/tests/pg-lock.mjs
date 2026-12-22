// Just enough of the PostgreSQL wire protocol to hold a lock from a second session, so
// contention tests need no client library or `psql`.
import crypto from 'node:crypto';
import net from 'node:net';

const hmac = (key, data) => crypto.createHmac('sha256', key).update(data).digest();

function frame(type, body) {
  const head = Buffer.alloc(type ? 5 : 4);
  if (type) head.write(type);
  head.writeInt32BE(body.length + 4, type ? 1 : 0);
  return Buffer.concat([head, body]);
}

const cstr = (s) => Buffer.from(`${s}\0`);

/** Runs `BEGIN; <sql>` and leaves the transaction open until the returned function is called. */
export async function holdLock(url, sql) {
  const { hostname, port, username, password, pathname } = new URL(url);
  const user = decodeURIComponent(username);
  const socket = net.connect(Number(port || 5432), hostname);
  let buffered = Buffer.alloc(0);
  let wake = () => {};
  socket.on('data', (chunk) => {
    buffered = Buffer.concat([buffered, chunk]);
    wake();
  });
  const failed = new Promise((_, reject) => socket.on('error', reject));

  async function message() {
    while (buffered.length < 5 || buffered.length < buffered.readInt32BE(1) + 1) {
      await Promise.race([new Promise((resolve) => (wake = resolve)), failed]);
    }
    const length = buffered.readInt32BE(1);
    const out = { type: String.fromCharCode(buffered[0]), body: buffered.subarray(5, length + 1) };
    buffered = buffered.subarray(length + 1);
    if (out.type === 'E') throw new Error(`postgres: ${out.body.toString().replaceAll('\0', ' ')}`);
    return out;
  }

  const startup = Buffer.concat([
    Buffer.from([0, 3, 0, 0]),
    cstr('user'), cstr(user),
    cstr('database'), cstr(pathname.slice(1)),
    Buffer.from([0]),
  ]);
  socket.write(frame(null, startup));

  const nonce = crypto.randomBytes(18).toString('base64');
  const firstBare = `n=,r=${nonce}`;
  for (let msg = await message(); msg.type !== 'Z'; msg = await message()) {
    if (msg.type !== 'R') continue;
    const method = msg.body.readInt32BE(0);
    if (method === 10) {
      const first = Buffer.from(`n,,${firstBare}`);
      const length = Buffer.alloc(4);
      length.writeInt32BE(first.length);
      socket.write(frame('p', Buffer.concat([cstr('SCRAM-SHA-256'), length, first])));
    } else if (method === 11) {
      const serverFirst = msg.body.subarray(4).toString();
      const fields = Object.fromEntries(serverFirst.split(',').map((f) => [f[0], f.slice(2)]));
      const salted = crypto.pbkdf2Sync(
        decodeURIComponent(password), Buffer.from(fields.s, 'base64'), Number(fields.i), 32, 'sha256',
      );
      const clientKey = hmac(salted, 'Client Key');
      const withoutProof = `c=biws,r=${fields.r}`;
      const signature = hmac(
        crypto.createHash('sha256').update(clientKey).digest(),
        `${firstBare},${serverFirst},${withoutProof}`,
      );
      const proof = Buffer.from(clientKey.map((byte, i) => byte ^ signature[i])).toString('base64');
      socket.write(frame('p', Buffer.from(`${withoutProof},p=${proof}`)));
    }
  }

  socket.write(frame('Q', cstr(`BEGIN; ${sql}`)));
  while ((await message()).type !== 'Z');
  return async () => {
    socket.end(frame('X', Buffer.alloc(0)));
    await new Promise((resolve) => socket.once('close', resolve));
  };
}
