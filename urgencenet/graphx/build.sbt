name := "urgencenet-graphx"
version := "0.1"
scalaVersion := "2.12.18"
val sparkVersion = "3.5.1"
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql"    % sparkVersion % "provided",
  "org.apache.spark" %% "spark-graphx" % sparkVersion % "provided")
