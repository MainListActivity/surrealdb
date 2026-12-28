DEFINE TABLE item SCHEMALESS;
DEFINE INDEX by_code ON TABLE item FIELDS code UNIQUE;
DEFINE ACCESS member ON DATABASE TYPE JWT URL "https://identity.invalid/jwks";
DEFINE QUOTA ON DATABASE DBNAME RULE max_items FOR RECORD MATCH EXACT item LIMIT 4;
CREATE item:a SET code = 'a', note = '多语言';
CREATE item:b SET code = 'b', note = 'two';
