SET ROLE ADMIN;
CREATE ROLE engineer;
CREATE ROLE analyst;
CREATE ROLE viewer;
GRANT ROLE engineer TO USER spark;
GRANT ROLE analyst TO USER superset;
GRANT ROLE engineer TO USER engineer;
GRANT ROLE analyst TO USER analyst;
GRANT ROLE viewer TO USER viewer;
