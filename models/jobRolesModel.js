const {mainDbPool} = require('../db');

const createJobRolesTable = async () => {
  const query = `
  CREATE TABLE IF NOT EXISTS job_roles (
    id INT AUTO_INCREMENT PRIMARY KEY,
    title VARCHAR(255) NOT NULL,
    status TINYINT(1) DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);
`;

  try {
    await mainDbPool.query(query);
    console.log("✅ job_roles table created successfully or already exists.");
  } catch (err) {
    console.error("❌ Error creating job_roles table:", err);
  }
};

module.exports = { createJobRolesTable };
