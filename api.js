// api.js
require('dotenv').config();
const express = require('express');
const pool    = require('./db');

const app  = express();
const PORT = process.env.PORT || 3000;

app.use(express.json());

// GET /messages — Récupérer tous les messages

app.get('/messages', async (req, res) => {
  try {
    // Paramètres de pagination optionnels
    const limit  = parseInt(req.query.limit)  || 50;
    const offset = parseInt(req.query.offset) || 0;

    const result = await pool.query(
      `SELECT id, topic, partition, "offset", key, payload, created_at
       FROM kafka_messages
       ORDER BY id DESC
       LIMIT $1 OFFSET $2`,
      [limit, offset]
    );

    const countResult = await pool.query('SELECT COUNT(*) FROM kafka_messages');
    const total = parseInt(countResult.rows[0].count);

    res.json({
      success: true,
      total,
      limit,
      offset,
      data: result.rows,
    });
  } catch (err) {
    console.error('Erreur GET /messages :', err.message);
    res.status(500).json({ success: false, error: err.message });
  }
});


// GET /messages/:id — Récupérer un message par ID

app.get('/messages/:id', async (req, res) => {
  const { id } = req.params;

  // Validation de l'ID
  if (isNaN(parseInt(id))) {
    return res.status(400).json({ success: false, error: 'ID invalide' });
  }

  try {
    const result = await pool.query(
      `SELECT id, topic, partition, "offset", key, payload, created_at
       FROM kafka_messages
       WHERE id = $1`,
      [parseInt(id)]
    );

    if (result.rows.length === 0) {
      return res.status(404).json({
        success: false,
        error: `Message avec id=${id} introuvable`,
      });
    }

    res.json({ success: true, data: result.rows[0] });
  } catch (err) {
    console.error(` Erreur GET /messages/${id} :`, err.message);
    res.status(500).json({ success: false, error: err.message });
  }
});


// GET /stats — Statistiques des messages

app.get('/stats', async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT
        COUNT(*)                  AS total_messages,
        COUNT(DISTINCT topic)     AS total_topics,
        COUNT(DISTINCT partition) AS total_partitions,
        MIN(created_at)           AS first_message,
        MAX(created_at)           AS last_message
      FROM kafka_messages
    `);

    res.json({ success: true, data: result.rows[0] });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});


// GET /health — Health check

app.get('/health', (req, res) => {
  res.json({ status: 'OK', timestamp: new Date().toISOString() });
});

// Démarrer le serveur
app.listen(PORT, () => {
  console.log(` API REST démarrée sur http://localhost:${PORT}`);
  console.log(`   GET /messages       — Liste tous les messages`);
  console.log(`   GET /messages/:id   — Récupère un message par ID`);
  console.log(`   GET /stats          — Statistiques`);
  console.log(`   GET /health         — Health check`);
});