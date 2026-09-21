select * from read_parquet('{{ env_var("SILVER_PATH", "/artifacts/silver") }}/geolocation.parquet')
