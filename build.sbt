
ThisBuild / scalaVersion := "2.12.19"

lazy val root = (project in file("."))
  .settings(
    name := "spark-excel-overlay",
    version := "0.1.0",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % "3.5.1" % "provided",
      "com.crealytics" % "spark-excel_2.12" % "3.5.1_0.20.4",
      "org.scalatest" %% "scalatest" % "3.2.18" % "test"
    )
  )
