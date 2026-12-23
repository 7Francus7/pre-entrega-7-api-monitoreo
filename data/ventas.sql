-- Unidades vendidas por mes. Datos ficticios.
CREATE TABLE ventas (mes TEXT PRIMARY KEY, unidades INTEGER NOT NULL, fuente TEXT NOT NULL);
INSERT INTO ventas VALUES
('2025-01', 800, 'archivo'),
('2025-02', 0, 'archivo'),
('2025-03', 960, 'archivo'),
('2026-01', 1200, 'actual'),
('2026-02', 1500, 'actual'),
('2026-03', 1350, 'actual');
