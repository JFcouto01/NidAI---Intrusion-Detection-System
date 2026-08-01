import pandas as pd
import numpy as np
import joblib
import xgboost as xgb
import sqlite3
import warnings
import os
import time
import requests
import json
from datetime import datetime
from collections import Counter

warnings.filterwarnings("ignore")


data_hoje = datetime.now().strftime('%Y-%m-%d')
CSV_ORIGINAL_JAVA  = f'/home/ubuntu/cicflow/CICFlowMeter/build/install/CICFlowMeter/bin/data/daily/{data_hoje}_Flow.csv'
MODEL_PATH         = 'XGB/ids_model_xgb.json'
LABEL_ENCODER_PATH = 'XGB/label_encoder_xgb.pkl'
DB_PATH            = 'ids_alertas.db'

# Configurações do LLM 
LIMITE_CONFIANCA_LLM = 50.0  
OLLAMA_URL           = "http://localhost:11434/api/generate"
OLLAMA_MODEL         = "granite4:3b"

# Quantos fluxos processar e enviar para a base de dados de cada vez
FLUXOS_POR_JANELA = 200

DICIONARIO_TRADUCAO = {
    'flow_duration': 'Flow Duration', 'tot_fwd_pkts': 'Total Fwd Packets', 'tot_bwd_pkts': 'Total Backward Packets',
    'totlen_fwd_pkts': 'Total Length of Fwd Packets', 'totlen_bwd_pkts': 'Total Length of Bwd Packets',
    'fwd_pkt_len_max': 'Fwd Packet Length Max', 'fwd_pkt_len_min': 'Fwd Packet Length Min',
    'fwd_pkt_len_mean': 'Fwd Packet Length Mean', 'fwd_pkt_len_std': 'Fwd Packet Length Std',
    'bwd_pkt_len_max': 'Bwd Packet Length Max', 'bwd_pkt_len_min': 'Bwd Packet Length Min',
    'bwd_pkt_len_mean': 'Bwd Packet Length Mean', 'bwd_pkt_len_std': 'Bwd Packet Length Std',
    'flow_byts_s': 'Flow Bytes/s', 'flow_pkts_s': 'Flow Packets/s', 'flow_iat_mean': 'Flow IAT Mean',
    'flow_iat_std': 'Flow IAT Std', 'flow_iat_max': 'Flow IAT Max', 'flow_iat_min': 'Flow IAT Min',
    'fwd_iat_tot': 'Fwd IAT Total', 'fwd_iat_mean': 'Fwd IAT Mean', 'fwd_iat_std': 'Fwd IAT Std',
    'fwd_iat_max': 'Fwd IAT Max', 'fwd_iat_min': 'Fwd IAT Min', 'bwd_iat_tot': 'Bwd IAT Total',
    'bwd_iat_mean': 'Bwd IAT Mean', 'bwd_iat_std': 'Bwd IAT Std', 'bwd_iat_max': 'Bwd IAT Max',
    'bwd_iat_min': 'Bwd IAT Min', 'fwd_psh_flags': 'Fwd PSH Flags', 'fwd_pkts_s': 'Fwd Packets/s',
    'bwd_pkts_s': 'Bwd Packets/s', 'pkt_len_min': 'Min Packet Length', 'pkt_len_max': 'Max Packet Length',
    'pkt_len_mean': 'Packet Length Mean', 'pkt_len_std': 'Packet Length Std', 'pkt_len_var': 'Packet Length Variance',
    'fin_flag_cnt': 'FIN Flag Count', 'syn_flag_cnt': 'SYN Flag Count', 'rst_flag_cnt': 'RST Flag Count',
    'psh_flag_cnt': 'PSH Flag Count', 'ack_flag_cnt': 'ACK Flag Count', 'urg_flag_cnt': 'URG Flag Count',
    'down_up_ratio': 'Down/Up Ratio', 'pkt_size_avg': 'Average Packet Size', 'bwd_seg_size_avg': 'Avg Bwd Segment Size',
    'fwd_header_len': 'Fwd Header Length', 'fwd_header_length': 'Fwd Header Length',
    'bwd_header_len': 'Bwd Header Length', 'bwd_header_length': 'Bwd Header Length',
    'init_fwd_win_byts': 'Init_Win_bytes_forward', 'init_bwd_win_byts': 'Init_Win_bytes_backward',
    'fwd_act_data_pkts': 'act_data_pkt_fwd', 'fwd_seg_size_min': 'min_seg_size_forward',
    'active_mean': 'Active Mean', 'active_std': 'Active Std', 'active_max': 'Active Max', 'active_min': 'Active Min',
    'idle_mean': 'Idle Mean', 'idle_std': 'Idle Std', 'idle_max': 'Idle Max', 'idle_min': 'Idle Min',
    
  
    'Total Fwd Packet': 'Total Fwd Packets',
    'Total Bwd packets': 'Total Backward Packets',
    'Total Length of Fwd Packet': 'Total Length of Fwd Packets',
    'Total Length of Bwd Packet': 'Total Length of Bwd Packets',
    'Packet Length Min': 'Min Packet Length',
    'Packet Length Max': 'Max Packet Length',
    'Bwd Segment Size Avg': 'Avg Bwd Segment Size',
    'FWD Init Win Bytes': 'Init_Win_bytes_forward',
    'Bwd Init Win Bytes': 'Init_Win_bytes_backward',
    'Fwd Act Data Pkts': 'act_data_pkt_fwd',
    'Fwd Seg Size Min': 'min_seg_size_forward'
}

ORDEM_EXATA_MODELO = [
    'Flow Duration', 'Total Fwd Packets', 'Total Backward Packets', 'Total Length of Fwd Packets',
    'Total Length of Bwd Packets', 'Fwd Packet Length Max', 'Fwd Packet Length Min', 'Fwd Packet Length Mean',
    'Fwd Packet Length Std', 'Bwd Packet Length Max', 'Bwd Packet Length Min', 'Bwd Packet Length Mean',
    'Bwd Packet Length Std', 'Flow Bytes/s', 'Flow Packets/s', 'Flow IAT Mean', 'Flow IAT Std', 'Flow IAT Max',
    'Flow IAT Min', 'Fwd IAT Total', 'Fwd IAT Mean', 'Fwd IAT Std', 'Fwd IAT Max', 'Fwd IAT Min', 'Bwd IAT Total',
    'Bwd IAT Mean', 'Bwd IAT Std', 'Bwd IAT Max', 'Bwd IAT Min', 'Fwd PSH Flags', 'Fwd Header Length',
    'Bwd Header Length', 'Fwd Packets/s', 'Bwd Packets/s', 'Min Packet Length', 'Max Packet Length',
    'Packet Length Mean', 'Packet Length Std', 'Packet Length Variance', 'FIN Flag Count', 'SYN Flag Count',
    'RST Flag Count', 'PSH Flag Count', 'ACK Flag Count', 'URG Flag Count', 'Down/Up Ratio', 'Average Packet Size',
    'Avg Bwd Segment Size', 'Init_Win_bytes_forward', 'Init_Win_bytes_backward', 'act_data_pkt_fwd',
    'min_seg_size_forward', 'Active Mean', 'Active Std', 'Active Max', 'Active Min', 'Idle Mean',
    'Idle Std', 'Idle Max', 'Idle Min'
]


# INTEGRAÇÃO LLM

def consultar_llm(dados_fluxo_dict: dict, classe_original: str, confianca_original: float):
    """
    Envia as features do fluxo para o Ollama e pede uma segunda opinião.
    Retorna (Nova Classe, Novo Benigno (0/1), Confiança Simulada, Prompt Enviado, Resposta LLM).
    """
    print(f"A pedir segunda opinião ao LLM (Confiança {confianca_original}% para {classe_original})...")
    
    features_chave = {k: v for k, v in dados_fluxo_dict.items() if k in [
        'Flow Duration', 'Total Fwd Packets', 'Total Backward Packets',
        'Flow Bytes/s', 'Flow Packets/s', 'SYN Flag Count', 'Init_Win_bytes_forward'
    ]}

    prompt = f"""
You are an expert SOC Tier 3 Analyst evaluating network traffic flows.
An initial IDS model flagged this flow as a potential '{classe_original}'.

Here are the key network flow metrics extracted from CICFlowMeter:
{json.dumps(features_chave, indent=2)}

Your task is to objectively analyze these metrics and determine if this is a genuine ATTACK or normal BENIGN traffic (a false positive).

EVALUATION GUIDELINES:
- ATTACK INDICATORS: Abnormally high packet rates (Flow Packets/s), excessive SYN flags without data transfer, extremely short flow durations combined with high packet volume, or highly suspicious initialization window sizes.
- BENIGN INDICATORS: Normal background noise, standard TCP handshakes (low packet count, expected flag ratios), or typical web traffic profiles.

Do not heavily bias towards either classification. Let the raw data dictate your conclusion.

Reply STRICTLY with ONE WORD only: "BENIGN" or "ATTACK".
"""
    
    payload = {
        "model": OLLAMA_MODEL,
        "prompt": prompt,
        "stream": False,
        "options": {
            "temperature": 0.1 
        }
    }

    try:
        start_time = time.time()
        response = requests.post(OLLAMA_URL, json=payload, timeout=120)
        response.raise_for_status()
        
        resultado_llm = response.json().get('response', '').strip()
        tempo_gasto = round(time.time() - start_time, 2)
        
        if "BENIGN" in resultado_llm.upper():
            print(f" LLM corrigiu para BENIGN (Demorou {tempo_gasto}s)")
            return 'BENIGN (Corrigido por IA)', 1, 99.0, prompt, resultado_llm
        else:
            print(f"LLM confirmou o ATAQUE (Demorou {tempo_gasto}s)")
            return f'{classe_original} (Confirmado por IA)', 0, 99.0, prompt, resultado_llm
            
    except Exception as e:
        erro_msg = f"Erro na API: {e}"
        print(f"Erro ao consultar LLM: {e}. A manter predição original.")
        return classe_original, 0, confianca_original, prompt, erro_msg



# BASE DE DADOS

def inicializar_bd(db_path: str):
    conn = sqlite3.connect(db_path)
    c = conn.cursor()
    c.execute('''
        CREATE TABLE IF NOT EXISTS alertas (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp   TEXT    NOT NULL,
            classe      TEXT    NOT NULL,
            confianca   REAL    NOT NULL,
            ip_origem   TEXT,
            ip_destino  TEXT,
            porta       TEXT,
            syn_flags   INTEGER,
            benigno     INTEGER NOT NULL,
            llm_prompt  TEXT,
            llm_response TEXT
        )
    ''')
    c.execute('''
        CREATE TABLE IF NOT EXISTS janelas (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp       TEXT    NOT NULL,
            total_fluxos    INTEGER NOT NULL,
            total_ataques   INTEGER NOT NULL,
            total_benignos  INTEGER NOT NULL
        )
    ''')
    conn.commit()
    conn.close()

def registar_janela_bd(db_path: str, alertas_batch: list, total_fluxos: int):
    conn = sqlite3.connect(db_path)
    c = conn.cursor()

    c.executemany('''
        INSERT INTO alertas (timestamp, classe, confianca, ip_origem, ip_destino, porta, syn_flags, benigno, llm_prompt, llm_response)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ''', alertas_batch)

    total_ataques  = sum(1 for alerta in alertas_batch if alerta[7] == 0)
    total_benignos = len(alertas_batch) - total_ataques

    c.execute('''
        INSERT INTO janelas (timestamp, total_fluxos, total_ataques, total_benignos)
        VALUES (?, ?, ?, ?)
    ''', (datetime.now().isoformat(timespec='seconds'), total_fluxos, total_ataques, total_benignos))

    conn.commit()
    conn.close()
    return total_ataques, total_benignos


# PREPARAÇÃO DE DADOS

def preparar_dataframe(df_bruto):
    df = df_bruto.rename(columns=DICIONARIO_TRADUCAO)
    df_final = pd.DataFrame(columns=ORDEM_EXATA_MODELO)

    for col in ORDEM_EXATA_MODELO:
        if col in df.columns:
            df_final[col] = df[col]
        else:
            df_final[col] = 0

    df_final = df_final.apply(pd.to_numeric, errors='coerce')
    df_final = df_final.replace([np.inf, -np.inf], np.nan).fillna(0)
    return df_final


# RELATÓRIO DE JANELA

def imprimir_relatorio_janela(alertas_batch: list, janela_label: str, total_global_ataques: int):
    ataques  = [a for a in alertas_batch if a[7] == 0]  # benigno == 0
    benignos = len(alertas_batch) - len(ataques)
    ts       = datetime.now().strftime('%H:%M:%S')

    if not ataques:
        print(f"[{ts}][{janela_label}]Tudo calmo — {benignos} fluxos benignos processados.")
        return

    tipos        = Counter(a[1] for a in ataques)           
    ips_origem   = Counter(a[3] for a in ataques)           
    ips_destino  = Counter(a[4] for a in ataques)           
    portas       = Counter(a[5] for a in ataques)           
    confianças   = [a[2] for a in ataques]                  

    conf_media   = sum(confianças) / len(confianças)
    conf_min     = min(confianças)
    conf_max     = max(confianças)

    print(f"[{ts}][{janela_label}] {len(ataques)} ataques | {benignos} benignos | Total acumulado: {total_global_ataques}")

    print(f"  ├─ Tipos de ataque detectados:")
    for tipo, contagem in tipos.most_common():
        barra = "█" * min(contagem, 30)
        print(f"  │    {tipo:<35} {contagem:>4}x  {barra}")

    top_origem = ips_origem.most_common(3)
    print(f"  ├─ Top IPs de origem:  " + "  |  ".join(f"{ip} ({c}x)" for ip, c in top_origem))

    top_destino = ips_destino.most_common(3)
    print(f"  ├─ Top IPs de destino: " + "  |  ".join(f"{ip} ({c}x)" for ip, c in top_destino))

    top_portas = portas.most_common(5)
    print(f"  ├─ Portas mais visadas: " + "  |  ".join(f":{p} ({c}x)" for p, c in top_portas))

    print(f"  ├─ Confiança do modelo:  mín={conf_min:.1f}%  méd={conf_media:.1f}%  máx={conf_max:.1f}%")

    print()


# PIPELINE 

def iniciar_pipeline_live():
    print("=" * 60)
    print("IDS a escutar tráfego")
    print("=" * 60)

    try:
        modelo_xgb = xgb.XGBClassifier()
        modelo_xgb.load_model(MODEL_PATH)
        le = joblib.load(LABEL_ENCODER_PATH)
        print("Modelo XGBoost e Label Encoder carregados.")
    except Exception as e:
        print(f"[ERRO] Falha ao carregar o modelo ou label encoder: {e}")
        return

    inicializar_bd(DB_PATH)
    print("Base de dados pronta.")

    print(f"A aguardar pela criação do ficheiro: {CSV_ORIGINAL_JAVA}...")
    while not os.path.exists(CSV_ORIGINAL_JAVA):
        time.sleep(2)
    
    while os.path.getsize(CSV_ORIGINAL_JAVA) == 0:
        time.sleep(1)

    print(f"LLM configurado ({OLLAMA_MODEL}) para avaliações de confiança < {LIMITE_CONFIANCA_LLM}%")
    print("Ficheiro detetado. A escutar novos fluxos...\n")

    janela_buffer = []
    total_global_ataques = 0
    janela_num = 0

    with open(CSV_ORIGINAL_JAVA, 'r') as f:
        linha_cabecalho = f.readline().strip()
        cabecalho = [coluna.strip() for coluna in linha_cabecalho.split(',')]
        
        col_src_ip   = next((c for c in cabecalho if c.lower() in ['source ip', 'src_ip', 'src ip']), None)
        col_dst_ip   = next((c for c in cabecalho if c.lower() in ['destination ip', 'dst_ip', 'dst ip']), None)
        col_dst_port = next((c for c in cabecalho if c.lower() in ['destination port', 'dst_port', 'dst port']), None)
        col_syn      = next((c for c in cabecalho if c.lower() in ['syn flag count', 'syn_flag_cnt']), None)

        f.seek(0, 2) 
        tempo_ultima_leitura = time.time()

        while True:
            linha = f.readline()
            
            if not linha:
                tempo_passado = time.time() - tempo_ultima_leitura
                
                if len(janela_buffer) > 0 and tempo_passado > 5.0:
                    print(f"[{datetime.now().strftime('%H:%M:%S')}]  Timeout atingido. A forçar processamento de {len(janela_buffer)} fluxos.")
                    df_janela = pd.DataFrame(janela_buffer, columns=cabecalho)
                    X = preparar_dataframe(df_janela)

                    previsoes = modelo_xgb.predict(X)
                    probabilidades = modelo_xgb.predict_proba(X)
                    classes = le.inverse_transform(previsoes)

                    alertas_batch = []
                    ts_janela = datetime.now().isoformat(timespec='seconds')
                    for idx, classe in enumerate(classes):
                        ip_origem = str(df_janela.iloc[idx][col_src_ip]) if col_src_ip else '0.0.0.0'
                        ip_destino = str(df_janela.iloc[idx][col_dst_ip]) if col_dst_ip else '0.0.0.0'
                        porta = str(df_janela.iloc[idx][col_dst_port]) if col_dst_port else '0'
                        syn_flags = int(df_janela.iloc[idx][col_syn]) if col_syn else 0
                        confianca = round(float(max(probabilidades[idx])) * 100, 2)
                        benigno = 1 if classe == 'BENIGN' else 0
                        
                        llm_prompt_txt = ""
                        llm_response_txt = ""

                        # INTERVENÇÃO DO LLM
                        if benigno == 0 and confianca < LIMITE_CONFIANCA_LLM:
                            dados_fluxo = X.iloc[idx].to_dict()
                            classe, benigno, confianca, llm_prompt_txt, llm_response_txt = consultar_llm(dados_fluxo, classe, confianca)

                        alertas_batch.append((ts_janela, classe, confianca, ip_origem, ip_destino, porta, syn_flags, benigno, llm_prompt_txt, llm_response_txt))
                    
                    ataques, benignos = registar_janela_bd(DB_PATH, alertas_batch, len(classes))
                    total_global_ataques += ataques
                    imprimir_relatorio_janela(alertas_batch, "Janela Extra (timeout)", total_global_ataques)
                    
                    janela_buffer.clear()
                    tempo_ultima_leitura = time.time()

                time.sleep(0.5) 
                continue
            
            tempo_ultima_leitura = time.time()
            valores = [valor.strip() for valor in linha.strip().split(',')]
            
            if len(valores) != len(cabecalho):
                continue
                
            janela_buffer.append(valores)

            if len(janela_buffer) >= FLUXOS_POR_JANELA:
                janela_num += 1
                df_janela = pd.DataFrame(janela_buffer, columns=cabecalho)
                
                X = preparar_dataframe(df_janela)
                previsoes = modelo_xgb.predict(X)
                probabilidades = modelo_xgb.predict_proba(X)
                classes = le.inverse_transform(previsoes)

                alertas_batch = []
                ts_janela = datetime.now().isoformat(timespec='seconds')
                for idx, classe in enumerate(classes):
                    ip_origem = str(df_janela.iloc[idx][col_src_ip]) if col_src_ip else '0.0.0.0'
                    ip_destino = str(df_janela.iloc[idx][col_dst_ip]) if col_dst_ip else '0.0.0.0'
                    porta = str(df_janela.iloc[idx][col_dst_port]) if col_dst_port else '0'
                    syn_flags = int(df_janela.iloc[idx][col_syn]) if col_syn else 0
                    confianca = round(float(max(probabilidades[idx])) * 100, 2)
                    benigno = 1 if classe == 'BENIGN' else 0

                    llm_prompt_txt = ""
                    llm_response_txt = ""

                    # INTERVENÇÃO DO LLM
                    if benigno == 0 and confianca < LIMITE_CONFIANCA_LLM:
                        dados_fluxo = X.iloc[idx].to_dict()
                        classe, benigno, confianca, llm_prompt_txt, llm_response_txt = consultar_llm(dados_fluxo, classe, confianca)

                    alertas_batch.append((ts_janela, classe, confianca, ip_origem, ip_destino, porta, syn_flags, benigno, llm_prompt_txt, llm_response_txt))

                ataques, benignos = registar_janela_bd(DB_PATH, alertas_batch, len(classes))
                total_global_ataques += ataques
                imprimir_relatorio_janela(alertas_batch, f"Janela {janela_num:>4}", total_global_ataques)

                janela_buffer.clear()

if __name__ == "__main__":
    try:
        iniciar_pipeline_live()
    except KeyboardInterrupt:
        print("\nIDS desligado com sucesso pelo utilizador.")
