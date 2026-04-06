CREATE TABLE IF NOT EXISTS Nodo (
    id_nodo TEXT PRIMARY KEY,
    size_kb INTEGER NOT NULL,
    ruta_directorio TEXT NOT NULL,
    estado INTEGER NOT NULL DEFAULT 1,   -- 1=activo, 0=inactivo
    ultima_actualizacion INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_nodo_estado ON Nodo (estado);

CREATE TABLE IF NOT EXISTS Archivo (
    id_archivo INTEGER PRIMARY KEY,
    nombre_archivo TEXT NOT NULL UNIQUE,
    size_kb INTEGER NOT NULL,
    fecha_creacion INTEGER NOT NULL,
    num_bloques INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS Bloque (
    id_archivo INTEGER NOT NULL,
    id_bloque INTEGER NOT NULL,
    id_nodo TEXT NOT NULL,
    estado INTEGER NOT NULL DEFAULT 1,   -- 1=disponible, 0=no disponible
    checksum TEXT NOT NULL,
    size_kb REAL NOT NULL,

    PRIMARY KEY (id_archivo, id_bloque, id_nodo),

    FOREIGN KEY (id_archivo) REFERENCES Archivo(id_archivo) ON DELETE CASCADE,
    FOREIGN KEY (id_nodo) REFERENCES Nodo(id_nodo) ON DELETE RESTRICT
);

CREATE INDEX IF NOT EXISTS idx_bloque_archivo_bloque
ON Bloque (id_archivo, id_bloque);
