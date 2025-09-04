from pymongo import MongoClient
from neo4j import GraphDatabase
from dotenv import load_dotenv
import os
import certifi

load_dotenv()
db_user = os.getenv("DBUSER")
db_secret = os.getenv("DBSECRET")
cluster_address = "cluster0.7wgscfr.mongodb.net"
mongo_uri = f"mongodb+srv://{db_user}:{db_secret}@{cluster_address}/?retryWrites=true&w=majority&appName=Cluster0"
mongo_client = MongoClient(mongo_uri, tlsCAFile=certifi.where())
db = mongo_client.clinica_estetica

NEO4J_URI = "bolt://localhost:7687"
NEO4J_USER = "neo4j"
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD")
neo4j_driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))

def limpar_neo4j(tx):
    print("Limpando base Neo4j...")
    tx.run("MATCH (n) DETACH DELETE n")

def migrar_dados():
    with neo4j_driver.session() as session:
        session.write_transaction(limpar_neo4j)

    print("Migrando clientes e profissionais...")
    clientes = list(db.clientes.find({}))
    profissionais = list(db.profissionais.find({}))

    with neo4j_driver.session() as session:
        for cliente in clientes:
            session.run("CREATE (:Cliente {cpf: $cpf, nome: $nome})", cpf=cliente['cpf'], nome=cliente['nome'])
        for profissional in profissionais:
            session.run("CREATE (:Profissional {id_mongo: $id, nome: $nome, especialidade: $especialidade})", 
                        id=str(profissional['_id']), nome=profissional['nome'], especialidade=profissional['especialidade'])
    print(f"{len(clientes)} clientes e {len(profissionais)} profissionais migrados.")

    print("Migrando agendamentos como relacionamentos...")
    agendamentos = list(db.agendamentos.find({}))

    count = 0
    with neo4j_driver.session() as session:
        for agendamento in agendamentos:
            session.run("""
                MATCH (c:Cliente {cpf: $cpf_cliente})
                MATCH (p:Profissional {id_mongo: $id_profissional})
                CREATE (c)-[:AGENDOU {servico: $servico, data: $data}]->(p)
            """, cpf_cliente=agendamento['cpf_cliente'], id_profissional=agendamento['id_profissional'], 
                 servico=agendamento['servico'], data=agendamento['data_hora'].isoformat())
            count += 1
    print(f"{count} relacionamentos de agendamento criados.")

if __name__ == "__main__":
    migrar_dados()
    neo4j_driver.close()
    mongo_client.close()
    print("Migração concluída com sucesso!")