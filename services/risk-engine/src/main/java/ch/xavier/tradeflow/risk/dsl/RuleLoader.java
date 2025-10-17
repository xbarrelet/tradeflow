package ch.xavier.tradeflow.risk.dsl;

import ch.xavier.tradeflow.risk.domain.ParsedRule;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

@Singleton
public class RuleLoader {
    private static final Logger LOG = LoggerFactory.getLogger(RuleLoader.class);

    private final RuleParser parser;

    public RuleLoader() {
        this.parser = new RuleParser();
    }

    public List<ParsedRule> loadRules(String rulesDirectory) {
        List<ParsedRule> allRules = new ArrayList<>();
        Path rulesPath = Paths.get(rulesDirectory);

        if (!Files.exists(rulesPath)) {
            LOG.warn("Rules directory does not exist: {}", rulesDirectory);
            return allRules;
        }

        try (Stream<Path> paths = Files.walk(rulesPath)) {
            paths.filter(Files::isRegularFile)
                 .filter(path -> path.toString().endsWith(".rule"))
                 .forEach(path -> {
                     try {
                         LOG.info("Loading rules from: {}", path);
                         String content = Files.readString(path);
                         List<ParsedRule> rules = parser.parseRules(content);
                         allRules.addAll(rules);
                         LOG.info("Loaded {} rules from {}", rules.size(), path.getFileName());
                     } catch (IOException e) {
                         LOG.error("Failed to read rule file: {}", path, e);
                     } catch (RuleParser.RuleParseException e) {
                         LOG.error("Failed to parse rule file: {}", path, e);
                     }
                 });
        } catch (IOException e) {
            LOG.error("Failed to walk rules directory: {}", rulesDirectory, e);
        }

        LOG.info("Loaded total of {} rules from {}", allRules.size(), rulesDirectory);
        return allRules;
    }
}
