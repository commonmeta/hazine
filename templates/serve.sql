
-- Quack listens on the loopback address hazine hands over; clients use an SSH
-- tunnel, which already encrypts, so Quack itself speaks plain HTTP.
-- Select only these columns: quack_serve also returns the token, which would
-- otherwise end up in the log.
SET VARIABLE quack_addr = 'quack:' || getenv('HAZINE_QUACK_ADDR');
SELECT listen_uri, listen_url
FROM quack_serve(getvariable('quack_addr'), token = getenv('QUACK_TOKEN'), disable_ssl = true);
