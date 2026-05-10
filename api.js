require('dotenv').config();
const express  = require('express');
const mongoose = require('mongoose');

const app  = express();
const PORT = process.env.PORT || 3000;

app.use(express.json());

// Schéma MongoDB
const messageSchema = new mongoose.Schema({
  topic:     String,
  partition: Number,
  offset:    String,
  key:       String,
  payload:   mongoose.Schema.Types.Mixed,
  createdAt: { type: Date, default: Date.now },
});
const Message = mongoose.model('Message', messageSchema);

// Connexion MongoDB
mongoose.connect(process.env.MONGO_URI || 'mongodb://localhost:27017/tp9db')
  .then(() => console.log('MongoDB connecté'));

/* GET /messages — 100 derniers messages */
app.get('/messages', async (req, res) => {
  try {
    const messages = await Message.find()
      .sort({ createdAt: -1 })
      .limit(100);
    res.json(messages);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

/* GET /messages/:id — un message par ID */
app.get('/messages/:id', async (req, res) => {
  try {
    const msg = await Message.findById(req.params.id);
    if (!msg) return res.status(404).json({ error: 'Message non trouvé' });
    res.json(msg);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.listen(PORT, () =>
  console.log(`API démarrée sur http://localhost:${PORT}`)
);