function requireAdmin(req, res, next) {
  const expected = process.env.ADMIN_TOKEN;
  const supplied = req.get("authorization") || "";

  if (!expected) {
    return res.status(503).json({
      error: "ADMIN_TOKEN is not configured on the server."
    });
  }

  if (supplied !== `Bearer ${expected}`) {
    return res.status(401).json({ error: "Unauthorized." });
  }

  next();
}

module.exports = { requireAdmin };
