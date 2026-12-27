import { Doris } from 'doris-typescript';
import { MySqlProtocolClient } from 'mysql-protocol';

const db = await Doris.open();
try {
  await db.query('CREATE TABLE traffic (id INT, city VARCHAR(30)) UNIQUE KEY(id)');
  const server = await db.listen({ password: 'local-example' });
  const endpoint = 'http://127.0.0.1:' + server.http.port + '/api/test/traffic/_stream_load';
  const response = await fetch(endpoint, {
    method: 'PUT',
    headers: {
      authorization: 'Basic ' + Buffer.from('root:local-example').toString('base64'),
      column_separator: ',',
      label: 'traffic_1',
    },
    body: '1,Paris\n2,Berlin\n1,Kyoto\n',
  });
  const load = await response.json();
  if (load.Status !== 'Success') throw new Error(load.Message);
  const client = await MySqlProtocolClient.connect({
    host: '127.0.0.1',
    port: server.mysql.port,
    user: 'root',
    password: 'local-example',
    database: 'test',
  });
  try {
    console.table(await client.queryRows('SELECT * FROM traffic ORDER BY id'));
  } finally {
    await client.close();
  }
} finally {
  await db.close();
}
