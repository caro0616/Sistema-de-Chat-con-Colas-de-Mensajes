#!/bin/bash
# test_chat.sh
# Script de prueba automática para chat con System V message queues
# Requiere tener instalado tmux

SESSION="chat_test"

# Iniciar nueva sesión de tmux
tmux new-session -d -s $SESSION -n servidor "./servidor"

# Abrir clientes en nuevas ventanas
tmux new-window -t $SESSION:1 -n cliente1 "./cliente Maria"
tmux new-window -t $SESSION:2 -n cliente2 "./cliente Juan"
tmux new-window -t $SESSION:3 -n cliente3 "./cliente Ana"

# Esperar un poco para que arranquen
sleep 2

# Enviar comandos a cada cliente
tmux send-keys -t $SESSION:1 "join General" C-m
tmux send-keys -t $SESSION:1 "Hola soy Maria" C-m

tmux send-keys -t $SESSION:2 "join General" C-m
tmux send-keys -t $SESSION:2 "Hola Maria, soy Juan" C-m

tmux send-keys -t $SESSION:3 "join Deportes" C-m
tmux send-keys -t $SESSION:3 "Hola, alguien en Deportes?" C-m

# Mostrar instrucciones
echo "--------------------------------------"
echo "Sesión de prueba iniciada en tmux."
echo "Usa el comando: tmux attach -t $SESSION"
echo "Para salir de tmux: Ctrl+b luego d (detach)."
echo "--------------------------------------"