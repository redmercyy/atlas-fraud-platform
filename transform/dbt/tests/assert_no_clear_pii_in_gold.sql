-- Aucune colonne personnelle (en clair ou hachée) ne doit exister dans staging ni dans gold.
-- Le test renvoie les colonnes fautives : zéro ligne = succès.
select table_schema, table_name, column_name
from information_schema.columns
where table_schema in ('staging', 'gold')
  and (
      column_name in ('first_name', 'last_name', 'full_name', 'birth_date', 'cin', 'phone',
                      'email', 'iban', 'address')
      or column_name like '%\_hash'
  )
