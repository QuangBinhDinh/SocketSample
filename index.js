import express from "express";
import { createServer } from "http";
import { dirname } from "path";
import { Server } from "socket.io";
import { fileURLToPath } from "url";
import sqlite3 from "sqlite3";
import { open } from "sqlite";

// open the database file
const db = await open({
  filename: "chat.db",
  driver: sqlite3.Database,
});

// create our 'messages' table (you can ignore the 'client_offset' column for now)
await db.exec(`
  CREATE TABLE IF NOT EXISTS messages (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      client_offset TEXT UNIQUE,
      content TEXT
  );
`);

const app = express();
const server = createServer(app);
const io = new Server(server);
const port = 3000;

const _dirname = dirname(fileURLToPath(import.meta.url));

app.get("/", (req, res) => {
  res.sendFile(`${_dirname}/index.html`);
});

io.on("connection", async (socket) => {
  console.log("A user connected");

  socket.on("CHAT_CHANNEL_1", async (msg, clientOffset, callback) => {
    let result;
    try {
      // store the message in the database
      result = await db.run(
        "INSERT INTO messages (content, client_offset) VALUES (?, ?)",
        msg,
        clientOffset
      );
    } catch (e) {
      if (e.errno === 19 /* SQLITE_CONSTRAINT */) {
        // the message was already inserted, so we notify the client
        callback();
      } else {
        // nothing to do, just let the client retry
      }
      return;
    }
    // include the offset with the message
    io.emit("CHAT_CHANNEL_1", msg, result.lastID);
    callback();
  });

  // server delivers missed messages
  if (!socket.recovered) {
    // if the connection state recovery was not successful
    console.log(
      "SERVER RECOVER: Message id offset:",
      socket.handshake.auth.serverOffset
    );
    try {
      await db.each(
        "SELECT id, content FROM messages WHERE id > ?",
        [socket.handshake.auth.serverOffset || 0],
        (_err, row) => {
          socket.emit("CHAT_CHANNEL_1", row.content, row.id);
        }
      );
    } catch (e) {}
  }

  // socket.on("WITH_CALLBACK", (msg, callback) => {
  //   // Process the message (for example, broadcast it)
  //   console.log("Processed message with callback:", msg);

  //   // Call the callback to acknowledge receipt
  //   // First arg is error (null if no error), second is the response
  //   callback("Hello", "World");
  // });

  // socket.onAny((eventName, ...args) => {
  //   console.log("Event name called: " + eventName); // 'hello'
  //   console.log(args);
  // });

  socket.on("disconnect", () => {
    console.log("A user disconnected");
  });
});

server.listen(port, () => {
  console.log(`Server is running on http://localhost:${port}`);
});

export default app;
