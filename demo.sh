#!/bin/bash


# Remove a placa virtual no fim: cleanup

cleanup() {
    echo -e "\nA desligar a interface e a limpar a rede"
    ip link delete eth-demo type dummy 2>/dev/null
    echo "Limpeza concluída"
    exit 0
}

# Executa cleanup ao detetar CTRL C
trap cleanup INT TERM EXIT

# Preparar a Rede

echo "[1] A configurar a placa de rede virtual (eth-demo)..."
modprobe dummy
ip link add eth-demo type dummy 2>/dev/null || true

ip link set dev eth-demo mtu 65535

ip link set eth-demo up

# Garantir que não há dados antigos
rm -f fluxos_ao_vivo.csv

echo -e "\n=========================================================="
echo " A escutar o tráfego"
echo "=========================================================="



# espera Enter
read -p "Pressione [ENTER] iniciar o simulação..."

# Injeção de Tráfego

echo -e "\n[2] A injetar pacotes na rede"

# Executa o tcpreplay - Escolher o ficheiro .pcap a utilizar
tcpreplay -i eth-demo -p 1000 ficheiros_pcap/bot.pcap

echo -e "\n[*] Ficheiro PCAP lido até ao fim."
echo "[*] Pressiona Ctrl+C para encerrar o script e destruir a placa de rede virtual."

# Mantém o script até Ctrl+C 
sleep infinity
