const {mainDbPool} = require('../db');

const createservicesTable = async () => {
  const query = `
  CREATE TABLE IF NOT EXISTS services (
    id INT AUTO_INCREMENT PRIMARY KEY,
    title VARCHAR(255) NOT NULL,
    status TINYINT(1) DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);
`;

  try {
    await mainDbPool.query(query);
    console.log("✅ services table created successfully or already exists.");
  } catch (err) {
    console.error("❌ Error creating services table:", err);
  }
};

module.exports = { createservicesTable };
