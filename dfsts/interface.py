"""
    SISTEMAS OPERATIVOS II
    ----------------------
    28 / 11 / 2025

 Edgar           
 Mauricio
 Pablo   
 José Antonio
"""

from PyQt5.QtCore import Qt
from PyQt5.QtGui import QIntValidator
import sys
import os
import shutil
import threading
import time
import grpc
from concurrent import futures
from proto import services_pb2_grpc as pb2_grpc
from node_server_sql import DistribuirServicer, MetadataSyncServicer
from PyQt5.QtCore import QTimer, QThread, pyqtSignal
from platformdirs import PlatformDirs
from PyQt5.QtWidgets import (
    QApplication, QVBoxLayout, QLabel, QMainWindow, QMessageBox,
    QStatusBar, QToolBar, QFrame, QTextEdit, QSpacerItem, QSizePolicy, QLineEdit,  
    QPushButton, QHBoxLayout, QWidget, QTabWidget, QAction, QGroupBox, QFormLayout, QScrollArea , QFileDialog
)
from windowTable import WindowTable, Table
from node_server_sql import (
    METADATA_UPDATED_CALLBACK, MULTICAST_PORT, MULTICAST_ADDR, NODE_ID, BASE_DIR, NODE_STORAGE_CAPACITY_KB, GRPC_PORT,
    on_nodo_anadido, on_nodo_removido, insert_node, obtener_archivos, distribuir_archivo_local, recuperar_archivo, obtener_todos_los_bloques, getMetadatos, eliminar_archivo
)


class HBox(QWidget):
	def __init__(self , label , input = None, parent= None):
		super().__init__(parent)
		hbox = QHBoxLayout()
		hbox.addStretch()
		hbox.addWidget(label)
		if input:
			hbox.addWidget(input)
		hbox.addStretch()
		self.setLayout(hbox)

class Boton(QPushButton):
    """Botón simple con atajos de estilo y señal conectable."""
    def __init__(self, texto: str, parent=None):
        super().__init__(texto, parent)
        self.setFixedSize(150, 50)
        self.setCursor(Qt.PointingHandCursor)
        self.setStyleSheet("""
            QPushButton {
                background-color: #004EF5;
                color: white;
                border-radius: 6px;
                padding: 6px 10px;
                font-family: "Times New Roman";
                font-size: 16px;
            }
            QPushButton:hover{
                background-color: #005EF5;
                color: white;
                border-radius: 6px;
                padding: 6px 10px;
                font-family: "Times New Roman";
                font-weight: bold;
                font-size: 16px;
            }
        """)
        self.window = None

    def showTableBloques(self):
        try:
            # Obtenemos los datos de la base de datos
            datos_bloques = obtener_todos_los_bloques()
            
            headers = ["ID Bloque", "Archivo", "ID Nodo", "Estado", "Tamaño (KB)"]
            tabla = Table(datos_bloques, headers)
            
            if self.window:
                self.window.close() # O self.window.deleteLater()
                self.window = None
            # Mostramos la ventana para la tabla
            self.window = WindowTable(tabla=tabla)
            
            self.window.show()
            self.window.raise_()  # la trae al frente
            self.window.activateWindow()
            
        except Exception as e:
            QMessageBox.critical(
                None,
                "Error al Cargar Tabla", 
                f"No se pudo cargar la tabla de bloques desde la base de datos.\nError: {e}"
            )
    
class BotonFile(QPushButton):
    """Botón simple con atajos de estilo y señal conectable."""
    def __init__(self, texto: str, parent=None):
        super().__init__(texto, parent)
        self.setFixedHeight(50)
        self.setCheckable(True)
        self.setCursor(Qt.PointingHandCursor)
        self.setStyleSheet("""
            QPushButton {
                background-color: white;
                color: black;
                padding: 6px 10px;
                border: None;
                font-size: 16px;
                font-family: "Arial";
            }
            QPushButton:checked {
                background-color: #4C99ED;
                color: white;
                border: 2px solid #004EF5; 
                font-size: 16px;
                font-family: "Arial";
                font-weight: bold;
            }
            QPushButton:hover{
                background-color: #4C99ED;
                color: white;
                border: 2px solid #004EF5; 
                font-size: 16px;
                font-family: "Arial";
                font-weight: bold;
            }
        """)

class Texto(QLabel):
    """Etiqueta de texto con estilo por defecto y ajuste de ancho."""
    def __init__(self, texto: str = "", parent=None):
        super().__init__(texto, parent)
        self.setWordWrap(True)
        self.setAlignment(Qt.AlignCenter)
        self.setStyleSheet("""
        QLabel {
            font-weight: bold;
            color: white; 
            font-size: 20px; 
        }""")
        # self.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Preferred)

class CajaText(QTextEdit):
    def __init__(self, parent=None):
        super().__init__(parent)
        self.setReadOnly(True)
        self.setStyleSheet("""
        QTextEdit {
            color: #2F2C2B ; 
            font-size: 24px;
            border: 2px solid #2738F5;
        }
        QTextEdit::viewport {
            border: 2px solid #2738F5;
        }
        """)
        # self.setFixedHeight(300)
        self.setMinimumHeight(300)
        self.setMinimumWidth(660)

class ScrollArea(QScrollArea):
    def __init__( self , frame , heigth=None , width=None , parent = None):
        super().__init__(parent)
        if heigth and width:
            self.setMinimumHeight(heigth)
            self.setMinimumWidth(width)
        self.setHorizontalScrollBarPolicy(Qt.ScrollBarAlwaysOff)
        self.setWidget(frame)
        self.setWidgetResizable(True)
        self.setStyleSheet("""
        QScrollBar:vertical {
            background: #67E0F0;
            width: 20px;
            margin: 0px;
        }
        QScrollBar::handle:vertical {
            background: #67C7F0;
            min-height: 20px;
            border-radius: 6px;
        }
        QScrollBar::add-line, QScrollBar::sub-line {
            background: none;
            border: none;
        }
        """)

class Title(QFrame):
    def __init__(self,parent = None):
        super().__init__(parent)
        self.setMaximumHeight(100)
        self.setStyleSheet("""
        QFrame {
            background-color: #2B77A6;
        }""")
        layout = QVBoxLayout()
        self.title = Texto("BUAP - FCC")  #label
        layout.addWidget(self.title)
        self.setLayout(layout)

class FilesContainer(QFrame):
    def __init__(self , parent = None):
        super().__init__(parent)
        self.setStyleSheet("background-color: white;border: 2px solid #2738F5;")
        self.botonSelected = None
        self.layout = QVBoxLayout()
        self.buttons = {}
        
        self.spacer = QSpacerItem(20, 20, QSizePolicy.Minimum, QSizePolicy.Expanding)    
        self.layout.addItem(self.spacer)    
        self.layout.setSpacing(0)
        self.layout.setContentsMargins(0, 0, 0, 0)
        self.setLayout(self.layout)
        
        self.load_initial_files() 

    def clear_file_list(self):
        if self.botonSelected:
            self.botonSelected.setChecked(False)
        self.botonSelected = None
        
        # Recorre el layout en reversa para eliminar los widgets correctamente
        for i in reversed(range(self.layout.count())):
            item = self.layout.itemAt(i)
            # No queremos eliminar el spacer si está presente
            if item != self.spacer:
                widget = item.widget()
                if widget is not None:
                    widget.deleteLater()
                self.layout.removeItem(item)
        self.buttons = {}
        
        if self.layout.indexOf(self.spacer) == -1:
             self.layout.addItem(self.spacer)


    def load_initial_files(self):     
        # Limpiamos la lista actual
        self.clear_file_list() 
        
        # Consultamos la base de datos para obtener los archivos
        try:
            from node_server_sql import obtener_archivos 
            file_data = obtener_archivos() 
        except ImportError:
            print("ERROR: No se pudo cargar obtener_archivos")
            return
        except Exception as e:
            print(f"ERROR: Falló la consulta a la DB: {e}")
            return

        # Creamos los botones
        if file_data:
            for namefile, file_id, size_kb in file_data:
                # Formato del botón para mostrar el tamaño
                button_text = f"{namefile} ({size_kb} KB)"
                boton = BotonFile(button_text)
                self.buttons[namefile] = boton
                
                boton.clicked.connect( lambda _, button=boton: self.selectedFile(button))
                
                # Insertar antes del spacer (que está en la última posición)
                self.layout.insertWidget(self.layout.count() - 1, boton)
                
    def selectedFile( self , button):
        if self.botonSelected:
            self.botonSelected.setChecked(False)
        self.botonSelected = button

class QTextBrowserLogger:
    def __init__(self, textbox):
        self.textbox = textbox 

    def write(self, message):
        if message.strip(): 
            self.textbox.insertPlainText(message + "\n\n") 
            self.textbox.ensureCursorVisible()

    def flush(self):
        pass # Requerido para compatibilidad con sys.stdout

class TitleList(QFrame):
    def __init__(self , parent = None):
        super().__init__(parent)
        self.setMaximumHeight(100)
        self.setStyleSheet("""
        QFrame {
            background-color: #2B77A6;
        }""")
        layout = QVBoxLayout()
        self.title = Texto("Sistema de Archivos Distribuidos")  #layout
        layout.addWidget(self.title)
        self.setLayout(layout)
        

class ListFiles(QFrame):
    def __init__(self,parent = None):
        super().__init__(parent)
        self.setMaximumHeight(250)
        self.setMinimumWidth(750)
        layout = QVBoxLayout()
        self.titleList = TitleList()
        self.listFiles = FilesContainer()
        self.scrollFile = ScrollArea(self.listFiles , 150 , 460)
        
        layout.addWidget(self.titleList)
        layout.addWidget(self.scrollFile)
        layout.setSpacing(0)
        layout.setContentsMargins(0, 0, 0, 0)
        self.setLayout(layout)

       
class LabelText(QLabel):
    def __init__(self, text, parent=None):
        super().__init__(text, parent)
        self.setWordWrap(True)
        self.setAlignment(Qt.AlignCenter)
        self.setStyleSheet("""
        QLabel {
            font-size: 20px;
            font-family: "Arial";
            border: none;
        }
        """)

class InputText(QLineEdit):
    def __init__(self, text, weightLabel=100 , heightLabel=50,parent=None):
        super().__init__(text,parent)
        self.setFixedWidth(weightLabel)
        self.setFixedHeight(heightLabel)
        self.setAlignment(Qt.AlignCenter)
        self.setStyleSheet("""color: white; font-size: 20px; font-family: "Arial"; background-color: #4C99ED; border: None""")

class FramePrincipal(QFrame):
    def __init__(self, parent=None):
        super().__init__(parent)
        # Layout principal
        layout = QVBoxLayout(self)
        
        self.layoutTam = QFormLayout()
        self.tam = InputText("100") 
        self.tam.setValidator(QIntValidator())
        self.layoutTam.addRow(HBox(LabelText("Tamaño de almacenamiento(MB)"), self.tam))
        self.buttonTam = Boton("Iniciar sistema")
        self.buttonTam.clicked.connect(self.sendSizeMemory)

        self.frameListFiles = ListFiles()  # Lista de archivos
        self.frameListFiles.hide()

        # Conexión de callback
        self.frameListFiles.listFiles.load_initial_files()  # Cargamos los archivos
        
        self.btn_descargar = Boton("Descargar archivo")
        self.btn_descargar.clicked.connect(self.dowloadFile)
        self.btn_descargar.hide()
        
        self.btn_eliminar = Boton("Eliminar archivo")
        self.btn_eliminar.clicked.connect(self.deteleFile)
        self.btn_eliminar.hide()
        
        self.btn_cargar = Boton("Subir archivo")
        self.btn_cargar.hide()
        self.btn_cargar.clicked.connect(self.uploadFile)
        
        # Botones adicionales como widgets separados
        self.btn_ver_tabla = Boton("Ver Tabla")
        self.btn_ver_tabla.hide()
        self.btn_ver_tabla.clicked.connect(self.btn_ver_tabla.showTableBloques)
        
        self.btn_ver_atributos = Boton("Ver atributos")
        self.btn_ver_atributos.clicked.connect(self.showMetadatos)
        self.btn_ver_atributos.hide()
        
        
        # Layout horizontal para botones (Descargar, Eliminar)
        layoutBotons = QHBoxLayout()
        layoutBotons.addStretch()
        layoutBotons.addWidget(self.btn_descargar , alignment=Qt.AlignCenter)
        layoutBotons.addSpacing(40)
        layoutBotons.addWidget(self.btn_eliminar , alignment=Qt.AlignCenter)
        layoutBotons.addSpacing(40)
        layoutBotons.addWidget(self.btn_cargar, alignment=Qt.AlignCenter)
        layoutBotons.addStretch()  # empuja los botones a la izquierda
        
        layoutBotons2 = QHBoxLayout()
        layoutBotons2.addStretch()
        layoutBotons2.addWidget(self.btn_ver_tabla, alignment=Qt.AlignCenter)
        layoutBotons2.addSpacing(40)
        layoutBotons2.addWidget(self.btn_ver_atributos, alignment=Qt.AlignCenter)
        layoutBotons2.addStretch()
        
        self.AtributosFile = CajaText()
        self.AtributosFile.hide()

        self.frameListFiles = ListFiles()  # Lista de archivos 
        self.frameListFiles.hide()
        
        self.spacer = QSpacerItem(20, 20, QSizePolicy.Minimum, QSizePolicy.Expanding)     
           
        layout.addLayout(self.layoutTam)
        layout.addWidget(self.buttonTam , alignment=Qt.AlignCenter)
        layout.addStretch()
        layout.addWidget(self.frameListFiles , alignment=Qt.AlignCenter)
        layout.addLayout(layoutBotons) # Añadir layout de botones al layout principal
        layout.addLayout(layoutBotons2) # Añadir layout de botones ver tablas y atributos
        layout.addWidget(self.AtributosFile , alignment=Qt.AlignCenter)
        layout.addItem(self.spacer)

        layout.setContentsMargins(0, 0, 0, 0)
        self.setLayout(layout)

    def sendSizeMemory(self):
        sizeMem = int(self.tam.text())
        if sizeMem < 50 or sizeMem > 100:
            QMessageBox.warning(self, "Tamaño de almacenamiento invalido", "El almacenamiento debe de ser entre 50MB y 100MB.")
        else:
            self.tam.setReadOnly(True)
            self.frameListFiles.show()
            self.btn_descargar.show()
            self.btn_eliminar.show()
            self.btn_cargar.show()
            self.btn_ver_tabla.show()
            self.btn_ver_atributos.show()
            self.AtributosFile.show()
            self.buttonTam.hide()

    def update_file_list_ui(self):
        self.frameListFiles.listFiles.load_initial_files()
        print("[UI] Lista de archivos actualizada desde la DB")

    def uploadFile(self):
        filesContainer = self.frameListFiles.listFiles
        scrollFiles = self.frameListFiles.scrollFile

        ruta , _ = QFileDialog.getOpenFileName(self, "Selecciona un archivo", "", "Todos los archivos (*)")
        if ruta:
            # Llama a la función del servidor para distribuir
            global distribuir_archivo_local
            distribuir_archivo_local(ruta)
            print(ruta)

            global METADATA_UPDATED_CALLBACK
            if METADATA_UPDATED_CALLBACK:
                METADATA_UPDATED_CALLBACK()

            """
            nameFile = os.path.basename(ruta)
            if nameFile not in filesContainer.buttons:
                print(nameFile)
                botonfile = BotonFile(nameFile)
                filesContainer.buttons[nameFile] = botonfile
                layoutBotons = filesContainer.layout
                
                botonfile.clicked.connect(lambda checked, current_button=botonfile: filesContainer.selectedFile(current_button))

                layoutBotons.removeItem(filesContainer.spacer)
                layoutBotons.addWidget(botonfile)
                filesContainer.spacer = QSpacerItem(20, 20, QSizePolicy.Minimum, QSizePolicy.Expanding)    
                layoutBotons.addItem(filesContainer.spacer)
                
                if filesContainer.botonSelected:
                    filesContainer.botonSelected.setChecked(False)
                filesContainer.botonSelected = botonfile
                botonfile.setChecked(True)
                
                scroll = scrollFiles.verticalScrollBar()
                scroll.rangeChanged.connect(lambda: scroll.setValue(scroll.maximum()))
            """

    def showMetadatos(self):
        filesContainer = self.frameListFiles.listFiles
        botonfile = filesContainer.botonSelected
        if botonfile and botonfile.isChecked():
            
            full_button_text = botonfile.text()
            namefile = full_button_text.split(' (')[0].strip() # Obtener solo el nombre
            
            print(f"[UI] Obteniendo metadatos para el archivo: {namefile}")
            
            try:
                cadena_metadatos = getMetadatos(namefile)
                self.AtributosFile.setPlainText(cadena_metadatos)
                
            except IndexError:
                msg = f"Error: No se encontraron metadatos para el archivo '{namefile}'."
                self.AtributosFile.setPlainText(msg)
                QMessageBox.warning(self, "Error de Metadatos", msg)
                
            except Exception as e:
                msg = f"Error inesperado al obtener metadatos para '{namefile}': {e}"
                self.AtributosFile.setPlainText(msg)
                QMessageBox.critical(self, "Error de Sistema", msg)

        else:
            self.AtributosFile.setPlainText("Seleccione un archivo de la lista para ver sus atributos.")
            QMessageBox.information(self, "Archivo no Seleccionado", "Por favor, selecciona un archivo de la lista.")


    def deteleFile(self):
        filesContainer = self.frameListFiles.listFiles
        botonfile = filesContainer.botonSelected 

        if not botonfile or not botonfile.isChecked():
            QMessageBox.warning(self, "Archivo no seleccionado", "Seleccione un archivo para eliminar.")
            return

        full_text = botonfile.text()    
        filename = full_text.split(' (')[0].strip()

        confirm = QMessageBox.question(
            self,
            "Confirmar eliminación",
            f"¿Seguro que deseas eliminar '{filename}' de la red distribuida?",
            QMessageBox.Yes | QMessageBox.No
        )

        if confirm != QMessageBox.Yes:
         return

        try:
            eliminar_archivo(filename)

            # Borrar botón de la interfaz
            layout = filesContainer.layout
            layout.removeWidget(botonfile)
            botonfile.setParent(None)
            botonfile.deleteLater()
            del filesContainer.buttons[filename]
            filesContainer.botonSelected = None

            if METADATA_UPDATED_CALLBACK:
                METADATA_UPDATED_CALLBACK()

            QMessageBox.information(self, "Eliminado",
                f"El archivo '{filename}' fue eliminado correctamente.")

        except Exception as e:
            QMessageBox.critical(
                self,
                "Error al eliminar",
                f"No se pudo eliminar '{filename}'. Error:\n{e}"
            )


    # Recuperamos el archivo de los nodos correspondientes
    def dowloadFile(self):
        filesContainer = self.frameListFiles.listFiles
        botonfile = filesContainer.botonSelected 

        if botonfile and botonfile.isChecked():
            
            full_button_text = botonfile.text()
            namefile = full_button_text.split(' (')[0] # Obtenemos el nombre del archivo

            print(f"[UI] Solicitando recuperación del archivo: {namefile}")
            global recuperar_archivo

            try:
                ruta_ensamblada = recuperar_archivo(namefile) 
            except Exception as e:
                ruta_ensamblada = None
                QMessageBox.critical(self, "Error de Red", f"Fallo al contactar la red para recuperar '{namefile}': {e}")
                return

            # Mover el archivo recuperado a la carpeta de descargas
            if ruta_ensamblada and os.path.exists(ruta_ensamblada):
                
                dirs = PlatformDirs()
                downloads_dir = dirs.user_downloads_dir
                
                os.makedirs(downloads_dir, exist_ok=True) # Asegura que la carpeta exista

                # Mover y renombrar si el archivo ya existe en Descargas
                final_path = os.path.join(downloads_dir, namefile)
                
                if os.path.exists(final_path):
                    n = 1
                    while True:
                        # Crea un nombre tipo: (1)_nombre.ext
                        new_name = os.path.join(downloads_dir, f"({n})_{namefile}")
                        if not os.path.exists(new_name):
                            final_path = new_name
                            break
                        n += 1
                
                try:
                    # shutil.move mueve o renombra el archivo
                    shutil.move(ruta_ensamblada, final_path)
                    QMessageBox.information(self, "Descarga Completa", f"Archivo '{namefile}' recuperado y guardado en:\n{final_path}")
                    print(f"[UI] Archivo guardado en: {final_path}")
                except Exception as e:
                    QMessageBox.critical(self, "Error al Mover", f"El archivo se recuperó, pero falló al moverlo a Descargas. Error: {e}")

            else:
                QMessageBox.warning(self, "Descarga Fallida", f"El sistema de archivos distribuido no pudo recuperar el archivo '{namefile}'.")
        else:
            QMessageBox.warning(self, "Archivo no Seleccionado", "Por favor, selecciona un archivo de la lista antes de descargar.")

class GRPCServerThread(QThread):
    def __init__(self, port, metadata_callback, parent=None):
        super().__init__(parent)
        self.port = port
        self.server = None
        self.metadata_callback = metadata_callback

    def run(self):
        self.server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        distrib_servicer = DistribuirServicer(callback=self.metadata_callback)
        metadata_servicer = MetadataSyncServicer(callback=self.metadata_callback)
        pb2_grpc.add_DistribuirServicer_to_server(distrib_servicer, self.server)
        pb2_grpc.add_MetadataSyncServicer_to_server(metadata_servicer, self.server)
        
        self.server.add_insecure_port(f"[::]:{self.port}")
        self.server.start()
        print(f"[gRPC] Servidor iniciado en puerto {self.port}")
        
        try:
            self.server.wait_for_termination()
        except Exception as e:
            print(f"[gRPC Thread] Terminación por excepción: {e}")
        finally:
            print("[gRPC Thread] Hilo finalizado.")

    # Detenemos el servidor
    def stop(self):
        if self.server:
            self.server.stop(0)
        # Detenemos el QThread
        if self.isRunning():
            self.quit()
            self.wait(5000) 

class MainWindow(QMainWindow):
    metadata_signal = pyqtSignal()
    def __init__(self):
        super().__init__()
        self.setWindowTitle("Sistema de Archivos Distribuidos")
        self.setMinimumSize(900, 700)
        self.principalWidget = QWidget() 
        self.title = Title()

        self.grpc_thread = None
        self.multicast_node = None

        # Iniciamos el hilo para el servidor
        # self.server_thread = threading.Thread(target=iniciar_sistema, daemon=True)
        # self.server_thread.start()

        self.main_frame_widget = FramePrincipal()
        self.metadata_signal.connect(self.main_frame_widget.update_file_list_ui)

        global METADATA_UPDATED_CALLBACK
        METADATA_UPDATED_CALLBACK = self.metadata_signal.emit

        QTimer.singleShot(0, self.startAplication)
        self.principal = ScrollArea(self.main_frame_widget)

        self.log_handler = QTextBrowserLogger(self.main_frame_widget.AtributosFile)
        sys.stdout = self.log_handler

        main_layout = QVBoxLayout()
        main_layout.addWidget(self.title)
        main_layout.addWidget(self.principal)

        self.setCentralWidget(self.principalWidget)
        self.principalWidget.setLayout(main_layout)
        main_layout.setContentsMargins(0, 0, 0, 0)
        main_layout.setSpacing(0)

    def startAplication(self):
        # Iniciamos el servidor gRPC usando el QThread
        from node_server_sql import (
            GRPC_PORT, MULTICAST_PORT, MULTICAST_ADDR, NODE_ID, BASE_DIR, NODE_STORAGE_CAPACITY_KB, 
            on_nodo_anadido, on_nodo_removido, insert_node
        )
        self.grpc_thread = GRPCServerThread(GRPC_PORT, metadata_callback=self.metadata_signal.emit)
        self.grpc_thread.start()
        
        # Inicia el nodo de red
        from Network_connection import NetworkNode
        
        self.multicast_node = NetworkNode(
            multicast_group=MULTICAST_ADDR,
            port=MULTICAST_PORT,
            node_id=NODE_ID,
            on_node_added=on_nodo_anadido,
            on_node_removed=on_nodo_removido
        )
        self.multicast_node.start()
        insert_node(NODE_ID, NODE_STORAGE_CAPACITY_KB, BASE_DIR)
        print("[UI] Aplicación y servicios de fondo iniciados.")

    def closeEvent(self, event):
        print("\n\tDeteniendo servicios...")
        
        if self.multicast_node is not None:
            try:
                self.multicast_node.stop()
                self.multicast_node.join()
            except Exception as e:
                pass
                
        if self.grpc_thread is not None:
            try:
                self.grpc_thread.stop() 
            except Exception as e:
                pass
        try:
            from node_server_sql import update_node_status, NODE_ID
            update_node_status(NODE_ID, False)
        except Exception:
            pass

        sys.stdout = sys.__stdout__
        event.accept()

if __name__ == '__main__':
    app = QApplication(sys.argv)
    window = MainWindow()
    window.show()
    sys.exit(app.exec_())
