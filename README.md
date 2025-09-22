

# Chat con Colas de Mensajes (System V IPC)

Este proyecto implementa un **chat multiusuario y multisala** en C usando **colas de mensajes de System V**.  
Consta de dos programas:

- `servidor`: administra las salas de chat, las colas, los usuarios y guarda historial.
- `cliente`: permite que un usuario se conecte al chat, se una a salas, envíe y reciba mensajes.

---

## Requisitos

- Linux (Ubuntu/Debian/Fedora/etc.)
- Paquete de compilación:
  ```bash
  sudo apt update
  sudo apt install build-essential
