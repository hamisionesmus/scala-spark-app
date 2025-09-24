name := "bigdata-analytics"

version := "1.0.0"

scalaVersion := "2.12.15"

organization := "com.analytics"

libraryDependencies ++= Seq(
  // Apache Spark
  "org.apache.spark" %% "spark-core" % "3.3.0",
  "org.apache.spark" %% "spark-sql" % "3.3.0",
  "org.apache.spark" %% "spark-mllib" % "3.3.0",
  "org.apache.spark" %% "spark-streaming" % "3.3.0",

  // Machine Learning
  "org.apache.spark" %% "spark-mllib" % "3.3.0",

  // Configuration
  "com.typesafe" % "config" % "1.4.2",

  // Logging
  "ch.qos.logback" % "logback-classic" % "1.2.11",
  "com.typesafe.scala-logging" %% "scala-logging" % "3.9.4",

  // JSON processing
  "com.fasterxml.jackson.core" % "jackson-core" % "2.13.3",
  "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.13.3",

  // Testing
  "org.scalatest" %% "scalatest" % "3.2.12" % Test,
  "org.scalamock" %% "scalamock" % "5.2.0" % Test
)

// Assembly plugin for fat JAR
assembly / assemblyJarName := "bigdata-analytics.jar"

assembly / mainClass := Some("com.analytics.BigDataApp")

// Merge strategy for assembly
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) => MergeStrategy.discard
  case x => MergeStrategy.first
}

// Compiler options
scalacOptions ++= Seq(
  "-deprecation",
  "-encoding", "UTF-8",
  "-feature",
  "-unchecked",
  "-Xfatal-warnings",
  "-Xlint",
  "-Ywarn-dead-code",
  "-Ywarn-numeric-widen",
  "-Ywarn-unused",
  "-Ywarn-unused-import"
)

// Test options
Test / parallelExecution := false

Test / testOptions += Tests.Argument("-oD")

// Publishing settings (optional)
publishMavenStyle := true

publishTo := {
  val nexus = "https://oss.sonatype.org/"
  if (isSnapshot.value)
    Some("snapshots" at nexus + "content/repositories/snapshots")
  else
    Some("releases" at nexus + "service/local/staging/deploy/maven2")
}

// Sonatype credentials
credentials += Credentials(
  "Sonatype Nexus Repository Manager",
  "oss.sonatype.org",
  sys.env.getOrElse("SONATYPE_USERNAME", ""),
  sys.env.getOrElse("SONATYPE_PASSWORD", "")
)

// License
licenses := Seq("Apache 2.0" -> url("http://www.apache.org/licenses/LICENSE-2.0"))

// SCM
scmInfo := Some(
  ScmInfo(
    url("https://github.com/hamisionesmus/scala-spark-app"),
    "scm:git@github.com:hamisionesmus/scala-spark-app.git"
  )
)

// Developers
developers := List(
  Developer(
    id = "hamisionesmus",
    name = "Hamisi Onesmus",
    email = "kilumohamisi@gmail.com",
    url = url("https://github.com/hamisionesmus")
  )
)