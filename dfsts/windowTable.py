import sys
from PyQt5.QtCore import Qt
from PyQt5.QtWidgets import QApplication, QWidget, QPushButton, QLabel, QVBoxLayout ,QScrollArea , QTableWidget , QHeaderView, QTableWidgetItem

class ScrollArea(QScrollArea):
    def __init__( self , frame , heigth=150 , width=460 , parent = None):
        super().__init__(parent)
        self.setMinimumHeight(heigth)
        self.setMinimumWidth(width)
        self.setHorizontalScrollBarPolicy(Qt.ScrollBarAlwaysOff)
        self.setWidget(frame)
        self.setWidgetResizable(True)
        

class Table(QTableWidget):
    # Modificamos el constructor para aceptar datos y cabeceras
    def __init__(self, data: list = None, headers: list = None, parent=None):
        
        # 1. Definir datos y cabeceras por defecto si no se proporcionan
        if data is None:
            # Lista vacía si no hay datos
            data = [] 
        
        if headers is None:
            # Cabeceras por defecto para la tabla de bloques
            headers = ["Archivo", "ID Bloque", "ID Nodo", "Estado", "Tamaño (KB)"]

        # 2. Inicializar la QTableWidget con el tamaño real de los datos
        num_rows = len(data)
        num_cols = len(headers)
        super().__init__(num_rows, num_cols, parent)
        
        # Aplica los estilos (sin cambios)
        self.setStyleSheet("""
        QTableWidget {
            background-color: #E6F4FF;
            alternate-background-color: #D6EDFF;
            gridline-color: #A8CFF0;
            border: 1px solid #8CBCE8;
            font-size: 14px;
            selection-background-color: #A3D4FF;
            selection-color: #003B73;
        }

        QHeaderView::section {
            background-color: #8DC9FF;
            color: #003B73;
            padding: 6px;
            border: 1px solid #7BB6E8;
            font-weight: bold;
        }
        /* ... (resto de estilos de QScrollBar, etc.) ... */
        """)
        
        # 3. Asignar las cabeceras
        self.setHorizontalHeaderLabels(headers)
        
        # 4. Rellenar la tabla con los datos dinámicos
        self.populate_table(data)
        
        # 5. Configuración final
        self.setAlternatingRowColors(True)
        self.horizontalHeader().setSectionResizeMode(QHeaderView.Stretch)
        self.verticalHeader().setVisible(False)
        self.setShowGrid(True)
        self.setSelectionMode(self.SingleSelection)
        self.setSelectionBehavior(self.SelectRows)


    def populate_table(self, data):
        """Método para poblar la tabla con los datos."""
        self.setRowCount(len(data))
        for r, row in enumerate(data):
            # Convertimos cada elemento a un string
            for c, val in enumerate(row):
                
                display_val = str(val)
                
                # Formateo de ESTADO (Columna 3)
                if c == 3:
                    display_val = "Disponible" if val == 1 else "No Disponible"
                
                # Formateo de TAMAÑO (Columna 4)
                elif c == 4 and isinstance(val, (int, float)):
                    display_val = f"{val:.2f} KB"

                item = QTableWidgetItem(display_val)
                
                if c in [0, 2, 4]:
                    item.setTextAlignment(Qt.AlignCenter)
                    
                self.setItem(r, c, item)

class WindowTable(QWidget):
    def __init__(self, tabla: QTableWidget = None, parent= None):
        super().__init__()
        self.setWindowTitle("Tabla de bloques")
        self.resize(800, 600) 
        layout = QVBoxLayout()

        if tabla is None:
            tabla = Table(data=[])
            
        scroll = ScrollArea(tabla)
        
        layout.addWidget(scroll)
        layout.setSpacing(0)
        layout.setContentsMargins(0, 0, 0, 0)
        self.setLayout(layout)