# Spark SQL Training – Answers

Spark 4.3 (PySpark) running locally in a Jupyter notebook, on [The Simpsons Dataset](https://www.kaggle.com/datasets/prashant111/the-simpsons-dataset) from Kaggle. The full notebook is in [`simpsons_sql.ipynb`](simpsons_sql.ipynb).

## Tables

The script lines table (from the exercise):
```python
df_lines = spark.read.format("com.databricks.spark.csv").options(header='true') \
    .load("C:/Users/adidi/pyspark/simpsons/simpsons_script_lines.csv")
df_lines.createOrReplaceTempView("lines_table")
```

New tables I created for the questions:
```python
## locations table (used in questions 1, 2, 3)
df_locations = spark.read.format("com.databricks.spark.csv").options(header='true') \
    .load("C:/Users/adidi/pyspark/simpsons/simpsons_locations.csv")
df_locations.createOrReplaceTempView("locations_table")

## episodes table (used in questions 4, 5)
df_episodes = spark.read.format("com.databricks.spark.csv").options(header='true') \
    .load("C:/Users/adidi/pyspark/simpsons/simpsons_episodes.csv")
df_episodes.createOrReplaceTempView("episodes_table")
```

## 1. The first 50 locations that have the word "Springfield" in them, ignoring letter case

`lower(name)` turns the location name into lower case, so `Springfield`, `SPRINGFIELD` and so on all match. `%` on both sides finds the word in any part of the name.

```python
spark.sql("SELECT * FROM locations_table WHERE lower(name) LIKE '%springfield%'") \
    .show(50, False)
```

Result:
```
+---+-----------------------------------------------+-----------------------------------------------+
|id |name                                           |normalized_name                                |
+---+-----------------------------------------------+-----------------------------------------------+
|3  |Springfield Elementary School                  |springfield elementary school                  |
|8  |Springfield Mall                               |springfield mall                               |
|10 |Springfield Nuclear Power Plant                |springfield nuclear power plant                |
|20 |Springfield Downs Dog Track                    |springfield downs dog track                    |
|21 |SPRINGFIELD DOWNS                              |springfield downs                              |
|23 |SPRINGFIELD DOWN                               |springfield down                               |
|24 |SPRINGFIELD DOWNS PARKING LOT                  |springfield downs parking lot                  |
|26 |Springfield Elementary School Playground       |springfield elementary school playground       |
|48 |Springfield Town Hall                          |springfield town hall                          |
|76 |Springfield Elementary School Hallway          |springfield elementary school hallway          |
|77 |Springfield Elementary School Cafeteria        |springfield elementary school cafeteria        |
|79 |Springfield Retirement Castle                  |springfield retirement castle                  |
|80 |Grampa's Room at Springfield Retirement Castle |grampa room at springfield retirement castle   |
|90 |Springfield Library                            |springfield library                            |
|103|Springfield Elementary School Yard             |springfield elementary school yard             |
|131|First Church of Springfield                    |first church of springfield                    |
|156|Springfield Elementary School Library          |springfield elementary school library          |
|176|Springfield Airport                            |springfield airport                            |
|192|Springfield Police Station                     |springfield police station                     |
|193|Springfield Courthouse Steps                   |springfield courthouse steps                   |
|195|Springfield High School Football Field         |springfield high school football field         |
|209|Springfield County                             |springfield county                             |
|216|Springfield                                    |springfield                                    |
|250|Lake Springfield                               |lake springfield                               |
|251|TOP OF MOUNT SPRINGFIELD                       |top of mount springfield                       |
|256|Springfield Plasma Center                      |springfield plasma center                      |
|261|Springfield Speedway                           |springfield speedway                           |
|264|Springfield General Hospital                   |springfield general hospital                   |
|270|Springfield Street                             |springfield street                             |
|271|Springfield Gorge                              |springfield gorge                              |
|272|SPRINGFIELD HOSPITAL HALLWAY                   |springfield hospital hallway                   |
|274|Springfield Elementary School Grounds          |springfield elementary school grounds          |
|282|Springfield Museum                             |springfield museum                             |
|288|DREAMLIKE SUBURBAN SPRINGFIELD STREET          |dreamlike suburban springfield street          |
|307|Springfield High School                        |springfield high school                        |
|316|Springfield High School Gym                    |springfield high school gym                    |
|327|SPRINGFIELD REVOLVING RESTAURANT               |springfield revolving restaurant               |
|330|SPRINGFIELD JEWELRY STORE                      |springfield jewelry store                      |
|346|SPRINGFIELD STARDUST BALLROOM                  |springfield stardust ballroom                  |
|364|SPRINGFIELD COMMUNITY COLLEGE REGISTRATION     |springfield community college registration     |
|370|SPRINGFIELD ART MUSEUM                         |springfield art museum                         |
|387|Springfield Convention Center                  |springfield convention center                  |
|391|Springfield Bank                               |springfield bank                               |
|409|SPRINGFIELD JAIL                               |springfield jail                               |
|412|Springfield National Forest                    |springfield national forest                    |
|442|Springfield Elementary School Bus Stop         |springfield elementary school bus stop         |
|449|Downtown Springfield                           |downtown springfield                           |
|451|Springfield Prison                             |springfield prison                             |
|453|SPRINGFIELD COUNTY JAIL                        |springfield county jail                        |
|459|RANDOM SHOTS OF SPRINGFIELD NUCLEAR POWER PLANT|random shots of springfield nuclear power plant|
+---+-----------------------------------------------+-----------------------------------------------+
only showing top 50 rows
```

## 2. 20 quotes located in any place that has "Jerusalem" in its name (JOIN)

Each line in `lines_table` holds only a `location_id`. The location names are in `locations_table`, so the two tables are joined on `lines_table.location_id = locations_table.id`, and the location name is filtered with `lower(...) LIKE '%jerusalem%'`.

```python
spark.sql("""
    SELECT loc.name AS location, l.raw_text AS quote
    FROM lines_table l
    JOIN locations_table loc ON l.location_id = loc.id
    WHERE lower(loc.name) LIKE '%jerusalem%'
""").show(20, False)
```

Result (lines from 2 locations, `JERUSALEM ROYAL PALACE` and `Jerusalem`):
```
+----------------------+------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
|location              |quote                                                                                                                                                                                     |
+----------------------+------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
|JERUSALEM ROYAL PALACE|(JERUSALEM ROYAL PALACE: ext. jerusalem royal palace - plaza - day)                                                                                                                       |
|JERUSALEM ROYAL PALACE|Bart Simpson: I'm bored. Send in my jester.                                                                                                                                               |
|JERUSALEM ROYAL PALACE|Krusty the Clown: Hey, hey, King David! (GOES INTO ROUTINE) Ha, ha, how ya doin'? Now I'm not saying Jezebel's easy, but before she moved to Sodom, it was known for its pottery. (LAUGHS)|
|JERUSALEM ROYAL PALACE|Bart Simpson: What else you got?                                                                                                                                                          |
|JERUSALEM ROYAL PALACE|Krusty the Clown: Ahh... yeah... well, wait a minute, I got somethin' on the Canaanites. (MOAN) They are so stupid.                                                                       |
|JERUSALEM ROYAL PALACE|Methuselah Grampa: (PAINED SOUNDS)                                                                                                                                                        |
|JERUSALEM ROYAL PALACE|Bart Simpson: Methuselah, my oldest friend. Who did this to you?                                                                                                                          |
|JERUSALEM ROYAL PALACE|Methuselah Grampa: (WEAK, PAINED GROAN) It was... Goliath.                                                                                                                                |
|JERUSALEM ROYAL PALACE|Bart Simpson: (PUZZLED) But Goliath is dead. I smote him myself. I smoted him good.                                                                                                       |
|JERUSALEM ROYAL PALACE|Methuselah Grampa: No, it was his son, Goliath Two.                                                                                                                                       |
|JERUSALEM ROYAL PALACE|Bart Simpson: (MELODRAMATIC) Nooo... (THEN, STEELY) Goliath Two is gonna pay. And this time it's biblical.                                                                                |
|Jerusalem             |(Jerusalem: EXT. JERUSALEM - FIELD OF BATTLE)                                                                                                                                             |
|Jerusalem             |Bart Simpson: (ANNOYED) Quiet, you.                                                                                                                                                       |
|Jerusalem             |Santa's Little Helper: Oh, you've gotten pretty fat, Davey...                                                                                                                             |
|Jerusalem             |Goliath/nelson: (OMINOUS) Let's get it on...                                                                                                                                              |
|Jerusalem             |Santa's Little Helper: See ya later, Davey.                                                                                                                                               |
|Jerusalem             |Bart Simpson: You killed my best friend.                                                                                                                                                  |
|Jerusalem             |"Crowd: (EXCITED ""WOOO"")"                                                                                                                                                               |
|Jerusalem             |Goliath/nelson: You killed my father. Who was like a best friend.                                                                                                                         |
|Jerusalem             |"Crowd: (BIGGER, MORE EXCITED ""WOOOOOO..."")"                                                                                                                                            |
+----------------------+------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
only showing top 20 rows
```

## 3. The 20 most used locations, with the count of lines spoken in them (GROUP BY)

The lines are joined with the locations to get the names, grouped by location, counted with `count(*)` and sorted from the highest count down.

```python
spark.sql("""
    SELECT loc.name AS location, count(*) AS lines_count
    FROM lines_table l
    JOIN locations_table loc ON l.location_id = loc.id
    GROUP BY loc.id, loc.name
    ORDER BY lines_count DESC
""").show(20, False)
```

Result:
```
+-------------------------------+-----------+
|location                       |lines_count|
+-------------------------------+-----------+
|Simpson Home                   |34571      |
|Springfield Elementary School  |7025       |
|Moe's Tavern                   |4597       |
|Springfield Nuclear Power Plant|3555       |
|Kwik-E-Mart                    |1452       |
|First Church of Springfield    |1397       |
|Simpson Living Room            |1366       |
|Springfield Street             |1326       |
|Springfield                    |1299       |
|Simpson Car                    |1223       |
|Street                         |1207       |
|Flanders Home                  |1151       |
|Springfield Town Hall          |1094       |
|Springfield Retirement Castle  |1043       |
|Burns Manor                    |982        |
|Springfield Mall               |912        |
|Simpson Kitchen                |816        |
|Courtroom                      |800        |
|Car                            |795        |
|Bart's Bedroom                 |757        |
+-------------------------------+-----------+
only showing top 20 rows
```

## 4. The seasons with the highest average IMDB rating

The episodes are grouped by season. For each season the query counts the episodes and averages `imdb_rating`. The values are stored as text, so they are converted with `try_cast`. Results are sorted from the highest average rating to the lowest.

```python
spark.sql("""
    SELECT try_cast(season AS INT) AS season,
           count(*) AS episodes,
           round(avg(try_cast(imdb_rating AS DOUBLE)), 2) AS avg_rating
    FROM episodes_table
    GROUP BY try_cast(season AS INT)
    ORDER BY avg_rating DESC
""").show(30, False)
```

Result: season 5 has the highest average rating (8.34). Season 28 has only 4 episodes because the dataset ends in the middle of that season.
```
+------+--------+----------+
|season|episodes|avg_rating|
+------+--------+----------+
|5     |22      |8.34      |
|7     |25      |8.32      |
|6     |25      |8.31      |
|4     |22      |8.27      |
|8     |25      |8.22      |
|3     |24      |8.15      |
|2     |22      |8.04      |
|9     |25      |7.84      |
|1     |13      |7.81      |
|10    |23      |7.57      |
|12    |21      |7.36      |
|11    |22      |7.29      |
|13    |22      |7.14      |
|14    |22      |7.08      |
|15    |22      |7.05      |
|16    |21      |7.04      |
|18    |22      |7.0       |
|19    |20      |6.94      |
|20    |21      |6.9       |
|17    |22      |6.86      |
|25    |22      |6.83      |
|21    |23      |6.82      |
|23    |22      |6.81      |
|22    |22      |6.8       |
|27    |22      |6.79      |
|24    |22      |6.78      |
|26    |22      |6.7       |
|28    |4       |6.6       |
+------+--------+----------+
```

## 5. My question: which are the 10 most watched episodes in the US?

The query sorts the episodes by `us_viewers_in_millions` and shows the season, air date and IMDB rating for each one.

```python
spark.sql("""
    SELECT title,
           try_cast(season AS INT) AS season,
           original_air_date,
           try_cast(us_viewers_in_millions AS DOUBLE) AS us_viewers_millions,
           try_cast(imdb_rating AS DOUBLE) AS imdb_rating
    FROM episodes_table
    WHERE try_cast(us_viewers_in_millions AS DOUBLE) IS NOT NULL
    ORDER BY us_viewers_millions DESC
""").show(10, False)
```

Result:
```
+------------------------+------+-----------------+-------------------+-----------+
|title                   |season|original_air_date|us_viewers_millions|imdb_rating|
+------------------------+------+-----------------+-------------------+-----------+
|"Bart Gets an ""F"""    |2     |1990-10-11       |33.6               |8.2        |
|Life on the Fast Lane   |1     |1990-03-18       |33.5               |7.5        |
|The Crepes of Wrath     |1     |1990-04-15       |31.2               |7.8        |
|Krusty Gets Busted      |1     |1990-04-29       |30.4               |8.3        |
|Homer's Night Out       |1     |1990-03-25       |30.3               |7.4        |
|Simpson and Delilah     |2     |1990-10-18       |29.9               |8.3        |
|Lisa's First Word       |4     |1992-12-03       |28.6               |8.5        |
|The Telltale Head       |1     |1990-02-25       |28.0               |7.7        |
|The Call of the Simpsons|1     |1990-02-18       |27.6               |7.9        |
|Homer's Odyssey         |1     |1990-01-21       |27.5               |7.5        |
+------------------------+------+-----------------+-------------------+-----------+
only showing top 10 rows
```

The most watched episode is "Bart Gets an F" (33.6 million viewers). 9 of the 10 are from seasons 1 and 2 (1990), while the highest rated seasons (question 4) are seasons 4–8. So the show had its largest audience in its first two years, before its highest rated seasons.
