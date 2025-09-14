import express, { type Request, type Response } from "express";
import cors from "cors";
import { WebSocketServer, WebSocket } from 'ws';
import { RTCPeerConnection, RTCSessionDescription } from 'werift';

const wsServer = new WebSocketServer({ port: 8080 });
const clients = new Map<string, { ws: WebSocket, pc: RTCPeerConnection, user: { id: string, name: string } }>();
const tracks: { [userId: string]: any } = {};

const app = express();
app.use(cors());


app.listen(3001, () => {
    console.log("Server running at PORT: 3001");
});

app.get("/users", (req: Request, res: Response) => {
  res.status(200).json(Array.from(clients.values()).map(c => c.user));
});

app.get("/getId", (req: Request, res: Response) => {
  const newId = idGenerator();
  res.status(200).json({ id: newId });
});

app.get("/", (req: Request, res: Response) => {
  res.status(200).send("Hello World");
});

function broadcast(message: any) {
    for (const client of clients.values()) {
        client.ws.send(JSON.stringify(message));
    }
}

function broadcastUserList() {
    const userList = Array.from(clients.values()).map(c => c.user);
    broadcast({ type: 'userList', users: userList });
}

const idGenerator = (() => {
  let id = 0;
  return () => ++id;
})();

wsServer.on('connection', (ws: WebSocket) => {
    const userId = Math.random().toString(36).substring(2);
    const pc = new RTCPeerConnection({
        iceServers: [{ urls: "stun:stun.l.google.com:19302" }]
    });

    // This event fires when we receive an audio track from a client
    pc.onTrack.subscribe((track) => {
        tracks[userId] = track;
        // When we get a track from one user, add it to every OTHER user's connection
        for (const [id, client] of clients.entries()) {
            if (id !== userId) {
                client.pc.addTrack(track);
            }
        }
    });

    pc.onIceCandidate.subscribe((candidate) => {
        ws.send(JSON.stringify({ type: 'ice-candidate', payload: candidate?.toJSON() }));
    });

    ws.on('message', async (data) => {
        const message = JSON.parse(data.toString());
        const payload = message.payload;

        switch (message.type) {
            case 'join':
                const user = { id: userId, name: payload.name || 'Anonymous' };
                clients.set(userId, { ws, pc, user });

                for (const existingUserId in tracks) {
                    if (existingUserId !== userId) {
                        pc.addTrack(tracks[existingUserId]);
                    }
                }
                console.log(`Client ${userId} connected as ${user.name}`);
                broadcastUserList();
                break;

            case 'offer':
                await pc.setRemoteDescription(new RTCSessionDescription(payload.sdp, payload.type));
                const answer = await pc.createAnswer();
                await pc.setLocalDescription(answer);
                ws.send(JSON.stringify({ type: 'answer', payload: answer }));
                break;

            case 'ice-candidate':
                await pc.addIceCandidate(payload);
                break;
        }
    });

    ws.on('close', () => {
        clients.delete(userId);
        delete tracks[userId];
        broadcastUserList();
        console.log(`Client ${userId} disconnected`);
    });
});