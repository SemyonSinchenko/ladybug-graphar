// LDBC SNB Interactive Short (IS1-IS7) and Complex (IC2, IC3, IC4, IC6, IC8, IC11, IC12,
// IC13) queries, as used by Ladybug's own test suite
// (ladybug/test/test_files/ldbc/ldbc_interactive/*.test, where the expected results live).
// Run against a database where the LDBC SF0.1 graph is attached with graphar_attach.
// The shell reads piped input line by line, so every query is kept on a single line.

// IS1
MATCH (n:Person {id: 933})-[:Person_isLocatedIn]->(p:Place) WHERE p.label = "City" RETURN n.firstName AS firstName, n.lastName AS lastName, n.birthday AS birthday, n.locationIP AS locationIP, n.browserUsed AS browserUsed, p.id AS cityId, n.gender AS gender, n.creationDate AS creationDate;

// IS2
MATCH (:Person {id: 21990232555803})<-[:Post_hasCreator|:Comment_hasCreator]-(message) WITH message,message.id AS messageId, message.creationDate AS messageCreationDate ORDER BY messageCreationDate DESC, messageId ASC LIMIT 10 MATCH (message)-[:replyOf_Post|:replyOf_Comment*1..2]->(post:Post), (post)-[:Post_hasCreator]->(person) RETURN messageId, CASE WHEN message.imageFile is NULL THEN message.content ELSE message.imageFile END AS messageContent, messageCreationDate, post.id AS postId, person.id AS personId, person.firstName AS personFirstName, person.lastName AS personLastName ORDER BY messageCreationDate DESC, messageId ASC;

// IS3
MATCH (n:Person {id: 1129})-[r:knows]-(friend) RETURN friend.id AS personId, friend.firstName AS firstName, friend.lastName AS lastName, r.creationDate AS friendshipCreationDate ORDER BY friendshipCreationDate DESC, personId ASC;

// IS4
MATCH (m:Post:Comment {id: 481036337190}) RETURN m.creationDate as messageCreationDate, CASE WHEN m.content is NULL THEN m.imageFile ELSE m.content END AS messageContent;

// IS5
MATCH (m:Post:Comment {id: 1030792151050})-[:Post_hasCreator|:Comment_hasCreator]->(p:Person) RETURN p.id AS personId, p.firstName AS firstName, p.lastName AS lastName;

// IS6
MATCH (m:Comment {id: 962072675825 })-[:replyOf_Post|:replyOf_Comment*1..2]->(p:Post)<-[:containerOf]-(f:Forum)-[:hasModerator]->(mod:Person) RETURN f.id AS forumId,f.title AS forumTitle,mod.id AS moderatorId,mod.firstName AS moderatorFirstName, mod.lastName AS moderatorLastName;

// IS7
MATCH (m:Post:Comment {id: 962072971887})<-[:replyOf_Comment|:replyOf_Post]-(c:Comment)-[:Comment_hasCreator]->(p:Person) OPTIONAL MATCH (m)-[:Comment_hasCreator|:Post_hasCreator]->(a:Person)-[r:knows]-(p) RETURN c.id AS commentId, c.content AS commentContent, c.creationDate AS commentCreationDate, p.id AS replyAuthorId, p.firstName AS replyAuthorFirstName, p.lastName AS replyAuthorLastName, CASE WHEN ID(r) IS NULL THEN False ELSE True END AS replyAuthorKnowsOriginalMessageAuthor;

// IC2
MATCH (:Person {id: 32985348834100 })-[:knows]-(friend:Person)<-[:Post_hasCreator|:Comment_hasCreator]-(message:Comment:Post) WHERE message.creationDate < 20120710024241920 RETURN friend.id AS personId, friend.firstName AS personFirstName, friend.lastName AS personLastName, message.id AS postOrCommentId, CASE WHEN message.content is NULL THEN message.imageFile ELSE message.content END AS postOrCommentContent, message.creationDate AS postOrCommentCreationDate ORDER BY postOrCommentCreationDate DESC, postOrCommentId ASC LIMIT 20;

// IC3
MATCH (countryX:Place {name: "Tunisia" }), (countryY:Place {name: "Peru" }), (person:Person {id: 17592186045813 }) WITH person, countryX, countryY LIMIT 1 MATCH (city:Place {label: "City"})-[:isPartOf]->(country:Place {label: "Country"}) WHERE list_contains([countryX.id, countryY.id], country.id) WITH person, countryX, countryY, collect(city.id) AS cities MATCH (person)-[:knows*1..2]-(friend)-[:Person_isLocatedIn]->(city) WHERE NOT person.id=friend.id AND NOT list_contains(cities, city.id) WITH DISTINCT friend, countryX, countryY MATCH (friend)<-[:Post_hasCreator|:Comment_hasCreator]-(message), (message)-[:Post_isLocatedIn|:Comment_isLocatedIn]->(country) WHERE 20120710024241920 > message.creationDate AND message.creationDate >= 20100710024241920 AND list_contains([countryX.id, countryY.id], country.id) WITH friend, CASE WHEN country.id=countryX.id THEN 1 ELSE 0 END AS messageX, CASE WHEN country.id=countryY.id THEN 1 ELSE 0 END AS messageY WITH friend, sum(messageX) AS xCount, sum(messageY) AS yCount WHERE xCount>0 AND yCount>0 RETURN friend.id AS friendId, friend.firstName AS friendFirstName, friend.lastName AS friendLastName, xCount, yCount, xCount + yCount AS xyCount ORDER BY xyCount DESC, friendId ASC LIMIT 20;

// IC4
MATCH (person:Person {id: 24189255812446 })-[:knows]-(friend:Person), (friend)<-[:Post_hasCreator]-(post:Post)-[:Post_hasTag]->(tag) WITH DISTINCT tag, post WITH tag, CASE WHEN 20120710024241920 > post.creationDate AND post.creationDate >= 20100710024241920 THEN 1 ELSE 0 END AS valid, CASE WHEN 20100710024241920 > post.creationDate THEN 1 ELSE 0 END AS inValid WITH tag, sum(valid) AS postCount, sum(inValid) AS inValidPostCount WHERE postCount>0 AND inValidPostCount=0 RETURN tag.name AS tagName, postCount ORDER BY postCount DESC, tagName ASC LIMIT 10;

// IC6
MATCH (knownTag:Tag { name: "Carl_Gustaf_Emil_Mannerheim" }) WITH knownTag.id as knownTagId MATCH (person:Person { id: 28587302322524 })-[:knows*1..2]-(friend) WHERE NOT person.id=friend.id WITH knownTagId, collect(distinct friend.id) as friends UNWIND friends as f MATCH (:Person {id: f})<-[:Post_hasCreator]-(post:Post), (post)-[:Post_hasTag]->(t:Tag{id: knownTagId}), (post)-[:Post_hasTag]->(tag:Tag) WHERE NOT t.id = tag.id WITH tag.name as tagName, count(post) as postCount RETURN tagName, postCount ORDER BY postCount DESC, tagName ASC LIMIT 10;

// IC8
MATCH (start:Person {id: 15393162789560})<-[:Post_hasCreator|:Comment_hasCreator]-(:Post:Comment)<-[:replyOf_Comment|:replyOf_Post]-(comment:Comment)-[:Comment_hasCreator]->(person:Person) RETURN person.id AS personId, person.firstName AS personFirstName, person.lastName AS personLastName, comment.creationDate AS commentCreationDate, comment.id AS commentId, comment.content AS commentContent ORDER BY commentCreationDate DESC, commentId ASC LIMIT 20;

// IC11
MATCH (person:Person {id: 13194139534668 })-[:knows*1..2]-(friend:Person) WHERE NOT person.id=friend.id WITH DISTINCT friend MATCH (friend)-[workAt:workAt]->(company:Organisation {label: "Company"})-[:Organisation_isLocatedIn]->(:Place {name: "Hungary", label: "Country" }) WHERE workAt.workFrom < 2011 RETURN friend.id AS personId, friend.firstName AS personFirstName, friend.lastName AS personLastName, company.name AS organizationName, workAt.workFrom AS organizationWorkFromYear ORDER BY organizationWorkFromYear ASC, personId ASC, organizationName DESC LIMIT 10;

// IC12
MATCH (tag:Tag)-[:hasType|:isSubclassOf*1..20]->(baseTagClass:TagClass) WHERE tag.name = "Monarch" OR baseTagClass.name = "Monarch" WITH collect(tag.id) as tags MATCH (:Person {id: 6597069767300 })-[:knows]-(friend:Person)<-[:Comment_hasCreator]-(comment:Comment)-[:replyOf_Post]->(:Post)-[:Post_hasTag]->(tag:Tag) WHERE list_contains(tags, tag.id) RETURN friend.id AS personId, friend.firstName AS personFirstName, friend.lastName AS personLastName, list_sort(collect(DISTINCT tag.name)) AS tagNames, count(DISTINCT comment) AS replyCount ORDER BY replyCount DESC, personId ASC LIMIT 20;

// IC13
MATCH (person1 {id: 768})-[path:knows* SHORTEST 1..20]-(person2 {id: 32985348833975}) RETURN length(path) AS shortestPathLength;
