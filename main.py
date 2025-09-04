import json
from bson import ObjectId
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from bson.json_util import dumps
from typing import List
from datetime import date
import os
from dotenv import load_dotenv

from db import (
    profissionais_collection, clientes_collection, agendamentos_collection, redis_client
)
from schemas import (
    ProfissionalCreate, ClienteCreate, AgendamentoCreate,
    RelatorioTopProfissionais, RelatorioServicosPopulares
)
from graphdatascience import GraphDataScience
from neo4j import GraphDatabase

load_dotenv()

app = FastAPI(
    title="API Avançada para Clínica de Estética",
    description="API com MongoDB, Redis (Cache, HLL, Bloom, Streams) e Neo4j (GDS).",
    version="2.0.0"
)

NEO4J_URI = "bolt://localhost:7687"
NEO4J_USER = "neo4j"
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD")
gds = GraphDataScience(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))

@app.post("/profissionais", summary="Cadastra um novo profissional", tags=["Cadastros"])
def criar_profissional(profissional: ProfissionalCreate):
    result = profissionais_collection.insert_one(profissional.dict())
    return {"id_inserido": str(result.inserted_id), "mensagem": "Profissional cadastrado com sucesso!"}

@app.post("/clientes", summary="Cadastra um novo cliente", tags=["Cadastros"])
def criar_cliente(cliente: ClienteCreate):
    if clientes_collection.find_one({"cpf": cliente.cpf}):
        raise HTTPException(status_code=400, detail="CPF já cadastrado")
    clientes_collection.insert_one(cliente.dict())
    return {"mensagem": "Cliente cadastrado com sucesso"}

@app.post("/agendamentos", summary="Cria um novo agendamento e notifica via Redis Stream", tags=["Cadastros"])
def criar_agendamento(agendamento: AgendamentoCreate):
    if not clientes_collection.find_one({"cpf": agendamento.cpf_cliente}):
        raise HTTPException(status_code=404, detail="Cliente não encontrado")
    try:
        if not profissionais_collection.find_one({"_id": ObjectId(agendamento.id_profissional)}):
            raise HTTPException(status_code=404, detail="Profissional não encontrado")
    except Exception:
        raise HTTPException(status_code=400, detail="ID do profissional inválido")

    result = agendamentos_collection.insert_one(agendamento.dict())
    id_agendamento = str(result.inserted_id)

    redis_client.xadd('novos_agendamentos', {
        'id_agendamento': id_agendamento,
        'cpf_cliente': agendamento.cpf_cliente,
        'id_profissional': agendamento.id_profissional
    })

    return {"mensagem": "Agendamento realizado e notificação enviada com sucesso", "id_agendamento": id_agendamento}

@app.get("/profissionais/busca", summary="Busca profissionais pelo nome (com cache)", tags=["Buscas"])
def buscar_profissional_por_nome(nome: str = Query(..., min_length=2)):
    cache_key = f"busca_profissional:{nome}"
    cached_result = redis_client.get(cache_key)

    if cached_result:
        print(">>> DADOS VINDOS DO CACHE (REDIS) <<<")
        return JSONResponse(content=json.loads(cached_result))

    print(">>> DADOS VINDOS DO BANCO (MONGODB) <<<")
    profissionais = list(profissionais_collection.find({"nome": {"$regex": nome, "$options": "i"}}))
    if not profissionais:
        raise HTTPException(status_code=404, detail="Nenhum profissional encontrado.")

    for p in profissionais:
        p["_id"] = str(p["_id"])

    redis_client.setex(cache_key, 300, json.dumps(profissionais))

    return profissionais

@app.post("/agendamentos/{cpf_cliente}/registrar-visita-diaria", summary="Registra visita única de cliente (HyperLogLog)", tags=["Métricas Redis"])
def registrar_visita_diaria(cpf_cliente: str):
    today_key = f"clientes_unicos:{date.today().isoformat()}"
    redis_client.pfadd(today_key, cpf_cliente)
    return {"mensagem": f"Visita do cliente {cpf_cliente} registrada para hoje."}

@app.get("/metricas/clientes-unicos-hoje", summary="Conta clientes únicos de hoje (HyperLogLog)", tags=["Métricas Redis"])
def contar_clientes_unicos_hoje():
    today_key = f"clientes_unicos:{date.today().isoformat()}"
    count = redis_client.pfcount(today_key)
    return {"data": date.today().isoformat(), "clientes_unicos_estimados": count}

@app.post("/promocoes/primeiro-agendamento/{cpf_cliente}", summary="Adiciona cliente à promoção (Bloom Filter)", tags=["Métricas Redis"])
def adicionar_cliente_promocao(cpf_cliente: str):
    try:
        redis_client.bf().reserve('promocao_primeira_visita', 0.01, 1000)
    except Exception:
        pass 

    redis_client.bf().add('promocao_primeira_visita', cpf_cliente)
    return {"mensagem": f"Cliente {cpf_cliente} adicionado à promoção."}

@app.get("/promocoes/verificar-cliente/{cpf_cliente}", summary="Verifica se cliente já usou promoção (Bloom Filter)", tags=["Métricas Redis"])
def verificar_cliente_promocao(cpf_cliente: str):
    existe = redis_client.bf().exists('promocao_primeira_visita', cpf_cliente)
    return {"cpf": cpf_cliente, "provavelmente_ja_participou": bool(existe)}

@app.get("/relatorios/profissionais-top", summary="Ranking de profissionais com mais agendamentos", tags=["Relatórios MongoDB"])
def get_top_profissionais():
    profissionais_collection.update_many({}, [{"$set": {"_id_str": {"$toString": "$_id"}}}])
    pipeline = [{"$group": {"_id": "$id_profissional", "total_agendamentos": {"$sum": 1}}}, {"$sort": {"total_agendamentos": -1}}, {"$lookup": {"from": "profissionais", "localField": "_id", "foreignField": "_id_str", "as": "profissional_info"}}, {"$unwind": "$profissional_info"}, {"$project": {"_id": 0, "nome_profissional": "$profissional_info.nome", "especialidade": "$profissional_info.especialidade", "total_agendamentos": 1}}]
    resultado = list(agendamentos_collection.aggregate(pipeline))
    if not resultado: return []
    return JSONResponse(content=json.loads(dumps(resultado)))

@app.get("/relatorios/servicos-populares", summary="Contagem de agendamentos por tipo de serviço", tags=["Relatórios MongoDB"])
def get_servicos_populares():
    pipeline = [{"$group": {"_id": "$servico", "quantidade": {"$sum": 1}}}, {"$sort": {"quantidade": -1}}, {"$project": {"_id": 0, "servico": "$_id", "total_agendamentos": "$quantidade"}}]
    resultado = list(agendamentos_collection.aggregate(pipeline))
    if not resultado: return []
    return JSONResponse(content=json.loads(dumps(resultado)))

@app.get("/analise/influencia-profissionais", summary="Ranking de influência de profissionais (Neo4j PageRank)", tags=["Análise de Grafos"])
def get_influencia_profissionais():
    try:
        G, _ = gds.graph.project('influencia_graph', ['Cliente', 'Profissional'], {'AGENDOU': {'orientation': 'UNDIRECTED'}})
        df = gds.pageRank.stream(G)
        gds.graph.drop(G)

        profissionais_df = df[df['nodeLabels'].apply(lambda x: 'Profissional' in x)]
        profissionais_df = profissionais_df.sort_values(by='score', ascending=False)

        node_ids = profissionais_df['nodeId'].tolist()
        query = "UNWIND $nodeIds AS id MATCH (p:Profissional) WHERE id(p) = id RETURN id, p.nome AS nome"
        with GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD)).session() as session:
            result = session.run(query, nodeIds=node_ids)
            nomes_map = {record['id']: record['nome'] for record in result}

        profissionais_df['nome'] = profissionais_df['nodeId'].map(nomes_map)

        return JSONResponse(content=json.loads(profissionais_df[['nome', 'score']].to_json(orient='records')))
    except Exception as e:
        gds.graph.drop('influencia_graph', failIfMissing=True)
        raise HTTPException(status_code=500, detail=f"Erro ao analisar o grafo: {e}")