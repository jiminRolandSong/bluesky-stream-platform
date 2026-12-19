-- 재시작할 때 이어 받을 커서. 행이 없으면 처음 시작이다(라이브 tail부터 받는다).
SELECT cursor_seq FROM ingest_cursor WHERE source = %(source)s
