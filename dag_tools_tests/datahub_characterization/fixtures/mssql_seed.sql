-- Invented names. "GateLogs" is mixed case on purpose: without one, a case
-- difference between publishers could not show up. Run by the workflow with
-- sqlcmd inside the container (SQL Server has no init folder).
CREATE DATABASE char_ms;
GO
USE char_ms;
GO
CREATE SCHEMA yard;
GO
CREATE TABLE yard.cranes (
    crane_id INT PRIMARY KEY,
    bay NVARCHAR(20) NOT NULL,
    lift_tonnes DECIMAL(8, 2)
);
INSERT INTO yard.cranes VALUES (1, 'east', 40.00), (2, 'west', 65.50);
CREATE TABLE yard.GateLogs (
    log_id INT PRIMARY KEY,
    gate NVARCHAR(20) NOT NULL,
    bay NVARCHAR(20) NOT NULL
);
INSERT INTO yard.GateLogs VALUES (1, 'g1', 'east'), (2, 'g2', 'west'), (3, 'g1', 'west');
GO
